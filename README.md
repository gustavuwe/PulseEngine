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

Traffic is split into three isolated flows:

1. **Ingestion (REST — Fastify):** `POST /api/v1/telemetry` validates the payload with TypeBox, appends the event to the `stream:telemetry:engine` Redis Stream via `XADD ... MAXLEN ~ 100000`, and immediately returns `202 Accepted` with the `streamId`. No PostgreSQL connection is touched on the request path.
2. **Processing and Batching (Worker — Redis Streams → PostgreSQL):** The consumer (`group:workers`) reads chunks of up to 200 events via `XREADGROUP ... COUNT 200 BLOCK 2000` and aggregates them in memory (`BatchFlusher`) by `5000 ms` window, `service_id`, and `metric_name` (`event_count`, `value_sum`, `value_min`, `value_max`, `error_count`). Every 5 seconds or 10,000 accumulated events, it flushes the entire batch in a single `INSERT ... SELECT * FROM UNNEST(...) ON CONFLICT DO UPDATE` statement and only calls `XACK` after PostgreSQL commits.
3. **Internal Read Layer (gRPC — Protobuf):** `MetricsService.GetMetrics` (`proto/metrics.proto`) queries pre-aggregated rollups from the partitioned `telemetry_rollups` table by `service_id` and `window_start` range, returning `average_value` and `total_events` over binary Protobuf for internal services.

---

## The Problem (Why not write directly to the database?)

Putting PostgreSQL on the critical path of a telemetry ingestion endpoint creates predictable bottlenecks under traffic spikes:

- **Connection pool exhaustion:** Every `POST` blocked on an `INSERT` holds a pool connection. During bursts of hundreds of concurrent requests, the pool saturates, wait queues grow, and edge latency degrades in a cascade.
- **Per-event write overhead:** Each individual `INSERT` pays for SQL parsing, planning, B-Tree index updates, WAL generation, and disk sync (`fsync`). For high-frequency telemetry, writing row by row burns I/O to store raw events that will almost always be queried as aggregates.
- **Read/write contention:** Ingestion spikes compete for CPU, shared buffers, and locks with analytical queries, increasing latency variance on both paths.

Decoupling ingestion with Redis Streams and in-memory rollups collapses thousands of raw events into a handful of pre-aggregated rows per 5-second window before touching PostgreSQL.

---

## Architecture Decisions & Trade-offs

| Decision | What it solves | Accepted trade-off |
| :--- | :--- | :--- |
| **Redis Streams + `202 Accepted`** | Removes PostgreSQL from the API request path, keeping ingestion decoupled with low response latency under bursts. | **Eventual consistency:** an event accepted with `202` only becomes visible to gRPC queries after the worker flushes (up to 5 seconds). |
| **In-memory batching + post-commit `XACK` + Graceful Shutdown + `MAXLEN ~ 100000`** | Collapses thousands of individual writes into one `INSERT ... UNNEST` statement; preserves *at-least-once* delivery by acknowledging the stream only after persistence; `SIGINT`/`SIGTERM` drains the in-memory buffer before exiting; `MAXLEN ~` caps Redis memory usage. | On an abrupt crash (`SIGKILL`) before flush, events stay in the PEL (*Pending Entries List*) and require claiming/reprocessing (`ON CONFLICT DO UPDATE` adds counters, so duplicate redelivery requires extra deduplication if exact-once semantics are needed). With `MAXLEN ~`, if the worker stays down long enough to exceed ~100k messages, older entries are trimmed. |
| **Daily `RANGE` partitioning (`window_start`) + composite index `(service_id, window_start DESC)`** | Enables Partition Pruning on time-range queries, keeps active indexes smaller in memory, and allows future retention via `DROP TABLE` on old partitions instead of `DELETE` + `VACUUM`. | Requires operational automation to pre-create daily partitions ahead of time (currently backed by a `DEFAULT` partition as fallback) and forces the partition key (`window_start`) into `PRIMARY KEY` and `UNIQUE` constraints. |
| **Explicit `pg.Pool` bounds (`max: 10`, `idleTimeoutMillis: 30000`, `connectionTimeoutMillis: 5000`)** | Prevents connection exhaustion on PostgreSQL under concurrency, releases idle connections after 30s, and fails fast after 5s instead of hanging indefinitely if the database is unreachable. | If concurrent read/write demand exceeds 10 active connections for more than 5s, new queries fail with a timeout rather than queuing indefinitely. |
| **gRPC + Protobuf for internal reads vs. REST at the external edge** | REST/JSON at the edge simplifies integration for external clients and telemetry agents; gRPC + Protobuf between internal services lowers serialization overhead and enforces a typed schema (`proto/metrics.proto`). | Adds `.proto` contract management and is less immediate to inspect manually with `curl` than HTTP/JSON. |

---

## When NOT to use this architecture

This design adds moving parts and operational overhead that are not justified for every workload. Avoid it when:

- **Write volume is low or steady:** if the application handles a few dozen requests per second, a direct `INSERT` into PostgreSQL with a properly sized pool is simpler, cheaper, and easier to operate.
- **Immediate strong consistency (*read-your-own-writes*) is required:** if callers must query the data milliseconds after a `POST`, the 5-second batching window and `202 Accepted` contract break that requirement.
- **The team does not want to operate messaging infrastructure:** running Redis Streams, consumer groups, lag/PEL monitoring, ongoing partition management, and a separate gRPC server increases the failure surface and maintenance cost.

---

## Benchmarks & Real Evidence (Local Environment)

All numbers below were measured from real end-to-end runs of the full pipeline on a local machine, with no estimates or extrapolations.

### Test Environment

- **OS:** Arch Linux (Kernel `7.2.15-arch1-1`, x86_64)
- **CPU:** Intel Core i7-9750H @ 2.60GHz (6 cores / 12 threads)
- **RAM:** 15 GiB
- **Node.js:** `v26.13.1`
- **PostgreSQL:** `16.16` (`postgres:16-alpine` on Docker)
- **Redis:** `8.10.3` (`redis:alpine` on Docker)

### Ingestion API Load Test (`scripts/load-test.ts`)

Executed against `node dist/apps/gateway/server.js` (`POST /api/v1/telemetry`), sending 5,000 events for `service_id: "auth"` at concurrency `100` (HTTP keep-alive) across 3 rotated metrics (`latency_ms`, `cpu_usage`, `memory_mb`):

| Metric | Real Result |
| :--- | :--- |
| Total sent | 5,000 requests |
| `202 Accepted` rate | 5,000 / 5,000 (**100.00%**) |
| Failures / other HTTP statuses | 0 |
| Total burst duration | 700.35 ms (0.700 s) |
| Throughput | **7,139.31 req/s** |
| Mean latency | 13.77 ms |
| p50 latency | 12.05 ms |
| p95 latency | 22.50 ms |
| p99 latency | 51.87 ms |
| Min / Max latency | 4.33 ms / 71.25 ms |

Through the asynchronous pipeline, all **5,000 events** flowed through the Redis Stream (`entries-read: 5000`, `pending: 0`, `lag: 0`) and were compacted by the Worker into **6 rollup rows** (2 five-second windows × 3 metrics) persisted in the daily partition `telemetry_rollups_12_18`.

### Graceful Shutdown Validation (`SIGTERM`)

In a separate 300-event burst (`service_id: "graceful-proof"`), the Worker received `SIGTERM` before the 5-second flush window expired:

- **Before `SIGTERM`:** `XPENDING = 300` in Redis and `0` persisted events in PostgreSQL.
- **After `SIGTERM` (exit code `0`):** `pending = 0` in Redis (`XACK` completed after commit) and `300` events persisted in `telemetry_rollups_12_18` with exact average `52.000000` (burst reference: `52.000000`).

### Partition Pruning & Index Scan Proof (`EXPLAIN (ANALYZE, BUFFERS)`)

To validate the query plan under realistic cardinality, the partitioned `telemetry_rollups` table was evaluated with **86,415 rollup rows** spread across the 5 daily partitions (`17,280` rows/day in `telemetry_rollups_12_16` through `telemetry_rollups_12_20` for 10 other services, keeping `service_id = 'auth'` exclusively with the 6 rollups generated by the 5,000-event burst).

Exact query executed by `src/grpc/server.ts`:

```sql
EXPLAIN (ANALYZE, BUFFERS)
SELECT COALESCE(SUM(value_sum) / NULLIF(SUM(event_count), 0), 0) AS average_value,
       COALESCE(SUM(event_count), 0) AS total_events
FROM telemetry_rollups
WHERE service_id = 'auth'
  AND window_start BETWEEN 1797616400000 AND 1797620100000;
```

Real execution plan returned by PostgreSQL:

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

- **Partition Pruning confirmed:** only `telemetry_rollups_12_18` was scanned; the other 4 populated partitions (`69,120` rows) and `telemetry_rollups_default` were pruned during planning.
- **Index Scan confirmed:** direct lookup on the partition child index derived from `idx_telemetry_rollups_service_ts (service_id, window_start DESC)`, reading only `3` buffer pages (`shared hit=3`) with `Execution Time: 0.039 ms`.

### End-to-End Consistency via gRPC Client (`GetMetrics`)

Checksum computed by `scripts/load-test.ts` during the 5,000-event burst:

```text
service_id:           auth
intervalo (epoch ms): 1797620004621 .. 1797620005316
expected_events:      5000
expected_avg_value:   54.800000
expected_errors:      250
```

Actual response returned by the gRPC client (`npm run grpc:client`) querying the same service over the last hour:

```text
Resposta gRPC: { average_value: 54.8, total_events: 5000 }
```

---

## Project Structure

```text
PulseEngine/
├── docker-compose.yml              # Redis and PostgreSQL 16
├── docs/                           # Architecture diagram (architecture.png)
├── proto/
│   └── metrics.proto               # gRPC contract (MetricsService.GetMetrics)
├── scripts/
│   └── load-test.ts                # HTTP load generator with latency percentiles and E2E checksum
└── src/
    ├── apps/
    │   ├── gateway/
    │   │   └── server.ts           # Fastify API (POST /api/v1/telemetry -> Redis XADD)
    │   └── worker/
    │       ├── batch-flusher.ts    # In-memory aggregation over 5s windows
    │       └── consumer.ts         # Redis Streams Consumer Group + flush + XACK + graceful shutdown
    ├── config/
    │   ├── db.ts                   # PostgreSQL Pool (max, idleTimeoutMillis, connectionTimeoutMillis)
    │   ├── env.ts                  # Environment variable validation with TypeBox
    │   └── redis.ts                # ioredis client
    ├── db/
    │   └── rollupsRepository.ts    # Batch upsert via UNNEST + ON CONFLICT DO UPDATE
    ├── grpc/
    │   ├── client.ts               # Test gRPC client (GetMetrics)
    │   └── server.ts               # gRPC server (port 50051)
    ├── schemas/
    │   └── telemetry.schema.ts     # TypeBox schema for ingestion payloads
    ├── scripts/
    │   └── migrate.sql             # Partitioned table, daily partitions, and composite index
    └── types/
        └── index.ts                # Event and aggregated bucket types
```

---

## Running Locally

### Prerequisites

- Docker and Docker Compose
- Node.js 22+ (tested on Node `v26.13.1`) and npm

### 1. Install dependencies and start infrastructure

```bash
npm install
docker compose up -d
```

### 2. Run the migration (partitioned table, daily partitions, and index)

```bash
npm run db:migrate
```

> **Note:** `src/scripts/migrate.sql` creates explicit daily partitions for the configured date window plus a `telemetry_rollups_default` fallback partition if you run outside that range.

### 3. Build and start the three processes (in separate terminals)

```bash
npm run build
```

**Terminal 1 — Ingestion API (port `3000`):**

```bash
npm start
# or in watch mode: npm run dev
```

**Terminal 2 — Redis Streams → PostgreSQL Worker:**

```bash
node dist/apps/worker/consumer.js
# or in watch mode: npm run dev:worker
```

**Terminal 3 — gRPC Server (port `50051`):**

```bash
node dist/grpc/server.js
# or in watch mode: npm run dev:grpc
```

### 4. Run the Load Test and verify via gRPC

**Terminal 4 — Send a 5,000-event burst (concurrency 100):**

```bash
npm run load-test
```

Optional environment variables:

```bash
TOTAL_REQUESTS=3000 CONCURRENCY=50 SERVICE_ID=auth npm run load-test
```

Wait for the Worker's 5-second flush window and query the aggregated metrics over gRPC:

```bash
npm run grpc:client
```

The `{ average_value, total_events }` output should match `expected_avg_value` and `expected_events` printed at the end of `load-test`.
