import type { Pool } from "pg";

export async function createTelemetryRollupsTable(pool: Pool): Promise<void> {
  await pool.query(
    `
    CREATE TABLE IF NOT EXISTS telemetry_rollups (
      id BIGSERIAL PRIMARY KEY,
      window_start BIGINT NOT NULL,
      service_id TEXT NOT NULL,
      metric_name TEXT NOT NULL,
      event_count INTEGER NOT NULL,
      value_sum FLOAT NOT NULL,
      value_min FLOAT NOT NULL,
      value_max FLOAT NOT NULL,
      error_count INTEGER NOT NULL,
      UNIQUE(window_start, service_id, metric_name)
    );

    CREATE INDEX IF NOT EXISTS idx_telemetry_rollup_service_ts
    ON telemetry_rollups (service_id, window_start);
  `
  );
}