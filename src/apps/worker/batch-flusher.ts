import { pool } from "../../config/db.js";
import type { EntryPayload, MetricBucket } from "../../types/index.js";

export class BatchFlusher {
  private maxBatchSize: number;
  private windowMs: number;
  private pendingIds: string[] = [];
  private buckets = new Map<string, MetricBucket>();
  private lastFlushAt = Date.now();

  constructor() {
    this.maxBatchSize = 10000;
    this.windowMs = 5000;
  }

  addBatch(entries: EntryPayload[], ids: string[]): void {
    for (const entry of entries) {
      const windowStart = Math.floor(entry.timestamp / this.windowMs) * this.windowMs; // truncation by 5000 ms (every event within 5ms will have same windowStart)
      const key = `${windowStart}:${entry.service_id}:${entry.metric_name}`;
      let bucket = this.buckets.get(key)

      if (!bucket) {
        bucket = {
          windowStart,
          service_id: entry.service_id,
          metric_name: entry.metric_name,
          count: 0,
          sum: 0,
          min: entry.value,
          max: entry.value,
          errorCount: 0,
        }
      }

      bucket.count += 1;
      bucket.sum += entry.value;

      bucket.min = Math.min(bucket.min, entry.value);
      bucket.max = Math.max(bucket.max, entry.value);
      bucket.errorCount += (entry.status >= 400 ? 1 : 0);
    }

    for (const id of ids) {
      this.pendingIds.push(id);
    }
  }

  shouldFlush(): boolean {
    if (this.pendingIds.length > 0) {
      return false
    }

    return (
      this.pendingIds.length >= this.maxBatchSize ||
      Date.now() - this.lastFlushAt >= this.windowMs
    )
  }

  getPendingBatch(): { buckets: MetricBucket[]; ids: string[] } {
    const batchBuckets = Array.from(this.buckets.values())
    const batchIds = [...this.pendingIds]

    return {
      buckets: batchBuckets,
      ids: batchIds
    }
  }

  clear(): void {
    this.buckets.clear();
    this.pendingIds = [];
    this.lastFlushAt = Date.now();
  }

  hasPending(): boolean {
    return this.pendingIds.length > 0
  }
}

await pool.query(`
  CREATE TABLE IF NOT EXISTS telemetry_rollups (
    window_start BIGINT NOT NULL,
    service_id TEXT NOT NULL,
    metric_name TEXT NOT NULL,
    PRIMARY KEY (window start, service id, metric name),
    event_count INTEGER NOT NULL,
    value_sum DOUBLE PRECISION NOT NULL,
    value_avg DOUBLE PRECISION NOT NULL,
    value_min DOUBLE PRECISION NOT NULL,
    value_max DOUBLE PRECISION NOT NULL,
    error_count INTEGER NOT NULL,
    error_rate DOUBLE PRECISION NOT NULL
  )
`);