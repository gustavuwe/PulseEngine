🇺🇸 [English Version](./README.md)

# PulseEngine

Pipeline assíncrono de ingestão e agregação de telemetria que desacopla o recebimento HTTP da escrita em banco relacional usando Redis Streams, batching em memória com janelas de 5 segundos, PostgreSQL particionado por dia e leitura interna via gRPC.

![Node.js](https://img.shields.io/badge/Node.js-26-339933?logo=node.js&logoColor=white)
![TypeScript](https://img.shields.io/badge/TypeScript-7.0-3178C6?logo=typescript&logoColor=white)
![Fastify](https://img.shields.io/badge/Fastify-5.12-000000?logo=fastify&logoColor=white)
![Redis Streams](https://img.shields.io/badge/Redis%20Streams-8.10-DC382D?logo=redis&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16.16-4169E1?logo=postgresql&logoColor=white)
![gRPC](https://img.shields.io/badge/gRPC-Protobuf-244C5A?logo=grpc&logoColor=white)

🎥 **[Assista ao breakdown da arquitetura no YouTube (11 min)](https://youtu.be/iVKjE9aZIvA?si=G-fFkrEM4Wdq8FeW)**

---

## Arquitetura

![Arquitetura do PulseEngine](./docs/architecture.png)

O sistema divide o tráfego em três fluxos isolados:

1. **Ingestão (REST — Fastify):** `POST /api/v1/telemetry` valida o payload com TypeBox, grava o evento no Redis Stream `stream:telemetry:engine` com `XADD ... MAXLEN ~ 100000` e responde imediatamente `202 Accepted` com o `streamId`. Nenhuma conexão com o PostgreSQL é aberta no caminho da requisição.
2. **Processamento e Batching (Worker — Redis Streams → PostgreSQL):** O consumidor (`group:workers`) lê blocos de até 200 eventos via `XREADGROUP ... COUNT 200 BLOCK 2000` e acumula os dados em memória (`BatchFlusher`), agregando por janela de `5000 ms`, `service_id` e `metric_name` (`event_count`, `value_sum`, `value_min`, `value_max`, `error_count`). A cada 5 segundos ou 10.000 eventos acumulados, persiste todo o lote em uma única instrução `INSERT ... SELECT * FROM UNNEST(...) ON CONFLICT DO UPDATE` e só executa `XACK` após o commit no PostgreSQL.
3. **Leitura Interna (gRPC — Protobuf):** O serviço `MetricsService.GetMetrics` (`proto/metrics.proto`) consulta os rollups agregados na tabela particionada `telemetry_rollups` filtrando por `service_id` e intervalo de `window_start`, retornando `average_value` e `total_events` em payload binário para consumidores internos.

---

## O Problema (Por que não escrever direto no banco?)

Colocar o PostgreSQL no caminho crítico de uma rota de telemetria gera gargalos previsíveis sob picos de tráfego:

- **Saturação de pool de conexões:** Cada `POST` bloqueado aguardando `INSERT` segura uma conexão do pool. Em bursts de centenas de requisições simultâneas, o pool esgota, filas de espera crescem e a latência da borda degrada em cascata.
- **Overhead de escrita por evento:** Cada `INSERT` individual paga o custo de parser SQL, planejamento, atualização de índices B-Tree, geração de WAL e sincronização em disco (`fsync`). Em telemetria de alta frequência, gravar evento a evento desperdiça I/O para armazenar dados que quase sempre serão consultados de forma agregada.
- **Contenção entre escrita e leitura:** Picos de ingestão competem por CPU, buffers compartilhados e locks com as consultas analíticas, aumentando a variância de latência nos dois lados.

Desacoplar com Redis Streams + rollups em batch transforma milhares de eventos brutos em poucas linhas pré-agregadas por janela de 5 segundos antes de tocar o PostgreSQL.

---

## Decisões de Arquitetura & Trade-offs

| Decisão | O que resolve | Trade-off assumido |
| :--- | :--- | :--- |
| **Redis Streams + `202 Accepted`** | Remove o PostgreSQL do caminho crítico da API, mantendo a ingestão desacoplada e com resposta rápida sob burst. | **Consistência eventual:** um evento aceito com `202` só aparece nas consultas gRPC após o flush do worker (até 5 segundos). |
| **Batching em memória + `XACK` pós-commit + *Graceful Shutdown* + `MAXLEN ~ 100000`** | Reduz milhares de escritas individuais a um único `INSERT ... UNNEST` idempotente; garante entrega *at-least-once* confirmando o stream somente após persistência; `SIGINT`/`SIGTERM` drena o buffer em memória antes de encerrar; `MAXLEN ~` limita crescimento de RAM no Redis. | Em crash abrupto (`SIGKILL`) antes do flush, os eventos permanecem no PEL (*Pending Entries List*) e exigem reprocessamento/claim (o `ON CONFLICT DO UPDATE` soma valores, então reentrega duplicada requer cuidado ou deduplicação adicional em cenários críticos). Com `MAXLEN ~`, se o worker ficar parado por tempo suficiente para exceder ~100k mensagens, entradas antigas são descartadas. |
| **Particionamento `RANGE` diário (`window_start`) + índice composto `(service_id, window_start DESC)`** | Permite *Partition Pruning* em consultas por intervalo de tempo, mantém índices ativos menores em memória e simplifica retenção futura via `DROP TABLE` de partições antigas em vez de `DELETE` + `VACUUM`. | Exige rotina operacional para criar novas partições diárias antecipadamente (atualmente cobertas pela partição `DEFAULT` como fallback) e obriga a chave de particionamento (`window_start`) a compor `PRIMARY KEY` e `UNIQUE`. |
| **Limite explícito de `pg.Pool` (`max: 10`, `idleTimeoutMillis: 30000`, `connectionTimeoutMillis: 5000`)** | Evita explosão de conexões no PostgreSQL sob concorrência, libera conexões ociosas após 30s e falha rápido após 5s em vez de travar indefinidamente quando o banco está indisponível. | Se a carga concorrente de leitura/escrita ultrapassar 10 conexões ativas por mais de 5s, novas queries falham com timeout em vez de enfileirar indefinidamente. |
| **gRPC + Protobuf na leitura interna vs. REST na borda externa** | REST/JSON na borda facilita integração de qualquer cliente externo ou agente de coleta; gRPC + Protobuf na comunicação serviço-a-serviço reduz overhead de serialização e impõe contrato tipado (`proto/metrics.proto`). | Adiciona etapa de gerenciamento de arquivo `.proto`, menos imediato para depuração manual via `curl` do que HTTP/JSON. |

---

## Quando NÃO usar essa arquitetura

Esta arquitetura adiciona componentes e complexidade operacional que não se justificam em qualquer cenário. Evite este desenho quando:

- **O volume de escrita é baixo ou constante:** se a aplicação recebe poucas dezenas de requisições por segundo, um `INSERT` direto no PostgreSQL com pool bem dimensionado é mais simples, barato e fácil de operar.
- **É exigida consistência forte imediata (*read-your-own-writes*):** se o cliente precisa consultar o dado no milissegundo seguinte ao `POST`, o atraso da janela de batching (5s) e o retorno `202 Accepted` quebram o requisito funcional.
- **O time não quer manter infraestrutura de mensageria:** introduzir Redis Streams, consumer groups, monitoramento de *lag*/PEL, criação contínua de partições e um servidor gRPC extra aumenta a superfície de falha e o custo de manutenção.

---

## Benchmarks & Provas Reais (Ambiente Local)

Todos os dados abaixo foram coletados em execução real do pipeline completo na máquina local, sem estimativas ou extrapolações.

### Ambiente Testado

- **SO:** Arch Linux (Kernel `7.2.15-arch1-1`, x86_64)
- **CPU:** Intel Core i7-9750H @ 2.60GHz (6 cores / 12 threads)
- **RAM:** 15 GiB
- **Node.js:** `v26.13.1`
- **PostgreSQL:** `16.16` (`postgres:16-alpine` em Docker)
- **Redis:** `8.10.3` (`redis:alpine` em Docker)

### Load Test da API de Ingestão (`scripts/load-test.ts`)

Execução contra `node dist/apps/gateway/server.js` (`POST /api/v1/telemetry`), disparando 5.000 eventos para `service_id: "auth"` com concorrência `100` (HTTP keep-alive) e 3 métricas rotacionadas (`latency_ms`, `cpu_usage`, `memory_mb`):

| Métrica | Resultado Real |
| :--- | :--- |
| Total enviado | 5.000 requisições |
| Taxa de `202 Accepted` | 5.000 / 5.000 (**100.00%**) |
| Falhas / outros status HTTP | 0 |
| Tempo total do burst | 700.35 ms (0.700 s) |
| Throughput | **7.139,31 req/s** |
| Latência média | 13.77 ms |
| Latência p50 | 12.05 ms |
| Latência p95 | 22.50 ms |
| Latência p99 | 51.87 ms |
| Latência min / max | 4.33 ms / 71.25 ms |

No pipeline assíncrono, os **5.000 eventos** passaram pelo Redis Stream (`entries-read: 5000`, `pending: 0`, `lag: 0`) e foram compactados pelo Worker em **6 linhas de rollup** (2 janelas de 5 segundos × 3 métricas) persistidas na partição diária `telemetry_rollups_12_18`.

### Validação de *Graceful Shutdown* (`SIGTERM`)

Em um burst separado de 300 eventos (`service_id: "graceful-proof"`), o Worker recebeu `SIGTERM` antes do vencimento da janela de 5 segundos:

- **Antes do `SIGTERM`:** `XPENDING = 300` no Redis e `0` eventos persistidos no PostgreSQL.
- **Após o `SIGTERM` (exit code `0`):** `pending = 0` no Redis (`XACK` concluído após commit) e `300` eventos persistidos em `telemetry_rollups_12_18` com média exata `52.000000` (referência do burst: `52.000000`).

### Prova de *Partition Pruning* e *Index Scan* (`EXPLAIN (ANALYZE, BUFFERS)`)

Para validar o plano de execução sob cardinalidade realista, a tabela particionada `telemetry_rollups` foi avaliada com **86.415 linhas de rollup** distribuídas nas 5 partições diárias (`17.280` linhas/dia em `telemetry_rollups_12_16` a `telemetry_rollups_12_20` para 10 outros serviços, preservando `service_id = 'auth'` exclusivamente com os 6 rollups gerados pelo burst de 5.000 eventos).

Query exata executada por `src/grpc/server.ts`:

```sql
EXPLAIN (ANALYZE, BUFFERS)
SELECT COALESCE(SUM(value_sum) / NULLIF(SUM(event_count), 0), 0) AS average_value,
       COALESCE(SUM(event_count), 0) AS total_events
FROM telemetry_rollups
WHERE service_id = 'auth'
  AND window_start BETWEEN 1797616400000 AND 1797620100000;
```

Plano real retornado pelo PostgreSQL:

```text
Aggregate  (cost=8.31..8.33 rows=1 width=16) (actual time=0.019..0.019 rows=1 loops=1)
  Buffers: shared hit=3
  ->  Index Scan using telemetry_rollups_12_18_service_id_window_start_idx on telemetry_rollups_12_18 telemetry_rollups  (cost=0.29..8.31 rows=1 width=12) (actual time=0.014..0.016 rows=6 loops=1)
        Index Cond: ((service_id = 'auth'::text) AND (window_start >= '1797616400000'::bigint) AND (window_start <= '1797620100000'::bigint))
        Buffers: shared hit=3
Planning:
  Buffers: shared hit=49
Planning Time: 0.335 ms
Execution Time: 0.039 ms
```

- **Partition Pruning confirmado:** somente `telemetry_rollups_12_18` foi acessada; as outras 4 partições populadas (`69.120` linhas) e `telemetry_rollups_default` foram eliminadas no planejamento.
- **Index Scan confirmado:** uso direto do índice particionado derivado de `idx_telemetry_rollups_service_ts (service_id, window_start DESC)`, lendo apenas `3` páginas em buffer (`shared hit=3`) com `Execution Time: 0.039 ms`.

### Consistência Ponta a Ponta via Cliente gRPC (`GetMetrics`)

Referência calculada pelo `scripts/load-test.ts` durante o burst de 5.000 eventos:

```text
service_id:           auth
intervalo (epoch ms): 1797620004621 .. 1797620005316
expected_events:      5000
expected_avg_value:   54.800000
expected_errors:      250
```

Retorno real do cliente gRPC (`npm run grpc:client`) consultando o mesmo serviço na última hora:

```text
Resposta gRPC: { average_value: 54.8, total_events: 5000 }
```

---

## Estrutura do Projeto

```text
PulseEngine/
├── docker-compose.yml              # Redis e PostgreSQL 16
├── docs/                           # Diagrama de arquitetura (architecture.png)
├── proto/
│   └── metrics.proto               # Contrato gRPC (MetricsService.GetMetrics)
├── scripts/
│   └── load-test.ts                # Gerador de carga HTTP com métricas de latência e checksum E2E
└── src/
    ├── apps/
    │   ├── gateway/
    │   │   └── server.ts           # API Fastify (POST /api/v1/telemetry -> Redis XADD)
    │   └── worker/
    │       ├── batch-flusher.ts    # Agregação em memória por janela de 5s
    │       └── consumer.ts         # Consumer Group Redis Streams + flush + XACK + graceful shutdown
    ├── config/
    │   ├── db.ts                   # Pool PostgreSQL (max, idleTimeoutMillis, connectionTimeoutMillis)
    │   ├── env.ts                  # Validação de variáveis de ambiente com TypeBox
    │   └── redis.ts                # Cliente ioredis
    ├── db/
    │   └── rollupsRepository.ts    # Upsert em lote via UNNEST + ON CONFLICT DO UPDATE
    ├── grpc/
    │   ├── client.ts               # Cliente gRPC de teste (GetMetrics)
    │   └── server.ts               # Servidor gRPC (porta 50051)
    ├── schemas/
    │   └── telemetry.schema.ts     # Schema TypeBox do payload de ingestão
    ├── scripts/
    │   └── migrate.sql             # Tabela particionada, partições diárias e índice composto
    └── types/
        └── index.ts                # Tipos de evento e bucket agregado
```

---

## Como Rodar Localmente

### Pré-requisitos

- Docker e Docker Compose
- Node.js 22+ (testado em Node `v26.13.1`) e npm

### 1. Instalar dependências e subir a infraestrutura

```bash
npm install
docker compose up -d
```

### 2. Aplicar a migration (tabela particionada, partições diárias e índice)

```bash
npm run db:migrate
```

> **Nota:** `src/scripts/migrate.sql` cria partições diárias explícitas para a janela de datas configurada e uma partição `telemetry_rollups_default` como fallback caso você execute em datas fora desse intervalo.

### 3. Compilar e subir os três processos (em terminais separados)

```bash
npm run build
```

**Terminal 1 — API de Ingestão (porta `3000`):**

```bash
npm start
# ou em modo watch: npm run dev
```

**Terminal 2 — Worker Redis Streams → PostgreSQL:**

```bash
node dist/apps/worker/consumer.js
# ou em modo watch: npm run dev:worker
```

**Terminal 3 — Servidor gRPC (porta `50051`):**

```bash
node dist/grpc/server.js
# ou em modo watch: npm run dev:grpc
```

### 4. Executar o Load Test e validar via gRPC

**Terminal 4 — Disparar burst de 5.000 eventos (concorrência 100):**

```bash
npm run load-test
```

Parâmetros opcionais via variáveis de ambiente:

```bash
TOTAL_REQUESTS=3000 CONCURRENCY=50 SERVICE_ID=auth npm run load-test
```

Aguarde a janela de flush de 5 segundos do Worker e consulte as métricas consolidadas via gRPC:

```bash
npm run grpc:client
```

O retorno `{ average_value, total_events }` deve bater exatamente com `expected_avg_value` e `expected_events` impressos ao final do `load-test`.
