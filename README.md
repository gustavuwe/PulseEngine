# PulseEngine: High-Throughput Telemetry Ingestion & Aggregation Service

A distributed, asynchronous telemetry ingestion pipeline engineered for high-throughput metric processing, sub-5ms API response latency, and low-latency aggregate reporting.

---

## Architecture Overview

```text
[ Client Traffic (k6 Stress Engine) ]
                  │
                  ▼ (HTTP POST /telemetry - JSON / Protocol Buffers)
       ┌─────────────────────┐
       │   Fast Ingestion    │ (Non-blocking Fastify / Go / Rust)
       │    API Gateway      │
       └──────────┬──────────┘
                  │ (Push payload / LPUSH)
                  ▼
       ┌─────────────────────┐
       │   Redis In-Memory   │ (Buffered Work Queue / Redis Stream)
       │      Queue          │
       └──────────┬──────────┘
                  │ (BRPOP / Consumer Groups in Batches)
                  ▼
       ┌─────────────────────┐
       │  Background Worker  │ (Aggregates moving metrics: p95, avg, counts)
       │       Engine        │
       └──────────┬──────────┘
                  │ (Batch INSERT / COPY via Connection Pool)
                  ▼
       ┌─────────────────────┐
       │  PostgreSQL Engine  │ (Partitioned Tables, B-Tree Indexes)
       └──────────▲──────────┘
                  │ (Binary Internal Query)
       ┌──────────┴──────────┐
       │  gRPC Internal API  │ (Low-latency Protobuf RPC for internal consumers)
       └─────────────────────┘