🇧🇷 [Versão em Português](./README.pt-br.md)

# PulseEngine

Asynchronous telemetry ingestion and aggregation pipeline that decouples HTTP ingestion from relational database writes using Redis Streams, in-memory 5-second window batching, daily range-partitioned PostgreSQL tables, and an internal gRPC read layer.

![Node.js](https://img.shields.io/badge/Node.js-26-339933?logo=node.js&logoColor=white)
![TypeScript](https://img.shields.io/badge/TypeScript-7.0-3178C6?logo=typescript&logoColor=white)
![Fastify](https://img.shields.io/badge/Fastify-5.12-000000?logo=fastify&logoColor=white)
![Redis Streams](https://img.shields.io/badge/Redis%20Streams-8.10-DC382D?logo=redis&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16.16-4169E1?logo=postgresql&logoColor=white)
![gRPC](https://img.shields.io/badge/gRPC-Protobuf-244C5A?logo=grpc&logoColor=white)

🎥 **[Watch the architecture breakdown on YouTube (11 min, PT-BR)](https://youtu.be/iVKjE9aZIvA?si=G-fFkrEM4Wdq8FeW)**

---

## Architecture

![PulseEngine Architecture](./docs/architecture.png)

- **Ingest (REST):** `POST /api/v1/telemetry` validates with TypeBox, runs `XADD` (`MAXLEN ~ 100000`), and returns `202 Accepted`. PostgreSQL is never touched on the HTTP path.
- **Aggregate (Worker):** Consumes via `XREADGROUP`, rolls up metrics in memory over 5s windows, flushes in one `INSERT ... UNNEST` upsert, and calls `XACK` only after commit.
- **Query (gRPC):** `MetricsService.GetMetrics` reads pre-aggregated rollups from daily partitioned tables over Protobuf.

---

## Benchmarks (Local)

Measured on a single machine (warmed-up API + `86,415` total rollup rows across 5 daily partitions).

| Metric | Result |
| :--- | :--- |
| **API Ingestion Peak** (`autocannon`, 5s, `c=20`) | **16,849 req/s** (`avg 0.75 ms`, `p50: 1 ms` / `p99: 1 ms`) |
| **E2E Checksum Script** (`load-test.ts`, 5k + 1k warm-up, `c=20`) | **11,908 req/s** (`p50: 1.61 ms` / `p99: 3.39 ms`, 100% `202 Accepted`) |
| **Write Compaction** | `5,000` raw events → **`6` rollup rows** |
| **Read Query (`EXPLAIN ANALYZE`)** | **`0.039 ms`** (Index Scan + Partition Pruning, `shared hit=3`) |
| **gRPC E2E Match** | `5,000` events, avg `54.8` (exact match with load generator checksum) |
| **Graceful Shutdown (`SIGTERM`)** | `300` in-flight events flushed + `XACK`ed before exit (`0` pending) |

<details>
<summary><strong>Concurrency scaling, EXPLAIN ANALYZE & environment</strong></summary>

**Environment:** Arch Linux (`7.2.15`), Intel i7-9750H (6C/12T), 15 GiB RAM, Node `v26.13.1`, PostgreSQL `16.16`, Redis `8.10.3`.

| Tool / Scenario | Concurrency | Throughput | Mean | p50 | p95 / p97.5* | p99 |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: |
| `autocannon` (5s, ~84k reqs) | 20 | **16,848.80 req/s** | 0.75 ms | 1 ms | 1 ms* | 1 ms |
| `autocannon` (5s, ~79k reqs) | 50 | 15,888.00 req/s | 2.67 ms | 3 ms | 4 ms* | 4 ms |
| `autocannon` (5s, ~80k reqs) | 100 | 16,026.40 req/s | 5.78 ms | 6 ms | 8 ms* | 9 ms |
| `load-test.ts` (5k + 1k warm-up) | 20 | **11,907.54 req/s** | 1.66 ms | 1.61 ms | 2.69 ms | 3.39 ms |
| `load-test.ts` (5k + 1k warm-up) | 50 | 11,334.06 req/s | 4.38 ms | 4.26 ms | 7.19 ms | 9.04 ms |
| `load-test.ts` (5k + 1k warm-up) | 100 | 11,115.46 req/s | 8.93 ms | 8.87 ms | 11.78 ms | 17.94 ms |

<sub>* `load-test.ts` reports `p95`; `autocannon` reports `p97.5`. Isolated sequential Redis `XADD` via `ioredis` (1,000 ops): `0.089 ms` avg (`p50: 0.078 ms`, `p99: 0.217 ms`).</sub>

Node's single-threaded event loop saturates at ~20 connections (~16.8k req/s); higher concurrency converts directly into event-loop queuing latency (Little's Law: `W = L / λ`).

```sql
EXPLAIN (ANALYZE, BUFFERS)
SELECT COALESCE(SUM(value_sum) / NULLIF(SUM(event_count), 0), 0) AS average_value,
       COALESCE(SUM(event_count), 0) AS total_events
FROM telemetry_rollups
WHERE service_id = 'auth'
  AND window_start BETWEEN 1797616400000 AND 1797620100000;
```

```text
Aggregate  (cost=8.31..8.33 rows=1 width=16) (actual time=0.019..0.019 rows=1 loops=1)
  Buffers: shared hit=3
  ->  Index Scan using telemetry_rollups_12_18_service_id_window_start_idx on telemetry_rollups_12_18 telemetry_rollups  (cost=0.29..8.31 rows=1 width=12) (actual time=0.014..0.016 rows=6 loops=1)
        Index Cond: ((service_id = 'auth'::text) AND (window_start >= '1797616400000'::bigint) AND (window_start <= '1797620100000'::bigint))
        Buffers: shared hit=3
Planning Time: 0.335 ms
Execution Time: 0.039 ms
```

Only `telemetry_rollups_12_18` was scanned; the other 4 populated partitions (`69,120` rows) were pruned at planning time.

</details>

---

## Key Trade-offs

| Decision | Benefit | Trade-off |
| :--- | :--- | :--- |
| **Redis Streams + `202`** | Keeps DB I/O and pool saturation off the HTTP path | Eventual consistency (up to 5s lag before reads) |
| **In-memory batching + post-commit `XACK`** | Cuts WAL/fsync overhead; drains cleanly on `SIGTERM` | *At-least-once* semantics (`SIGKILL` can trigger redelivery); `MAXLEN ~ 100k` trims under long outages |
| **Daily `RANGE` partitions + composite index** | Partition pruning on reads; fast retention via `DROP TABLE` | Requires partition creation automation; `window_start` must be part of `PK`/`UNIQUE` |
| **Bounded `pg.Pool` (`max: 10`, `timeout: 5s`)** | Prevents DB connection exhaustion; fails fast | Queries fail instead of queuing indefinitely under sustained saturation |
| **gRPC internal / REST external** | Easy edge integration + low-overhead typed internal reads | Extra `.proto` contract; harder to inspect manually than JSON |

> **When NOT to use this:** low/steady write volume, strict *read-your-own-writes* consistency, or teams that don't want the operational overhead of Redis Streams and partition management.

---

## Quick Start

**Requirements:** Docker + Node.js 22+

```bash
# 1. Install, start Redis & Postgres, run migrations, and build
npm install
docker compose up -d
npm run db:migrate
npm run build
```

Start the three services in separate terminals:

```bash
npm start                          # Ingestion API (:3000)
node dist/apps/worker/consumer.js  # Redis -> Postgres Worker
node dist/grpc/server.js           # gRPC Read Server (:50051)
```

Run the load test and verify E2E consistency via gRPC (after the 5s flush window):

```bash
npm run load-test
npm run grpc:client
```

<details>
<summary><strong>Project Structure</strong></summary>

```text
PulseEngine/
├── docker-compose.yml
├── docs/architecture.png
├── proto/metrics.proto
├── scripts/load-test.ts
└── src/
    ├── apps/gateway/server.ts       # Fastify REST ingestion
    ├── apps/worker/
    │   ├── batch-flusher.ts         # 5s in-memory aggregation
    │   └── consumer.ts              # Redis Streams consumer + graceful shutdown
    ├── config/                      # pg.Pool, ioredis, TypeBox env
    ├── db/rollupsRepository.ts      # UNNEST bulk upsert
    ├── grpc/                        # gRPC server & test client
    ├── schemas/telemetry.schema.ts
    └── scripts/migrate.sql          # Partitioned schema & indexes
```

</details>
