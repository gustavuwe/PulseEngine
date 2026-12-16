import type { Pool } from "pg";
import type { MetricBucket } from "../types/index.js";

export async function saveRollupsPostgres(pool: Pool, buckets: MetricBucket[]): Promise<void> {

  const windowStarts: number[] = [];
  const servicesId: string[] = [];
  const metricsNames: string[] = [];
  const counts: number[] = [];
  const sums: number[] = [];
  const mins: number[] = [];
  const maxs: number[] = [];
  const errorCounts: number[] = [];

  for (const b of buckets) {
    windowStarts.push(b.windowStart);
    servicesId.push(b.service_id);
    metricsNames.push(b.metric_name);
    counts.push(b.count);
    sums.push(b.sum);
    mins.push(b.min);
    maxs.push(b.max);
    errorCounts.push(b.errorCount);
  };

  await pool.query(
    `
        INSERT INTO telemetry_rollups (window_start, service_id, metric_name, event_count, value_sum, value_min, value_max, error_count)
        SELECT * FROM UNNEST (
          $1::bigint[],
          $2::text[],
          $3::text[],
          $4::int[],
          $5::float8[],
          $6::float8[],
          $7::float8[],
          $8::int[]
        )
        ON CONFLICT (window_start, service_id, metric_name) DO UPDATE SET
          event_count = telemetry_rollups.event_count + EXCLUDED.event_count,
          value_sum   = telemetry_rollups.value_sum + EXCLUDED.value_sum,
          value_min   = LEAST(telemetry_rollups.value_min, EXCLUDED.value_min),
          value_max   = GREATEST(telemetry_rollups.value_max, EXCLUDED.value_max),
          error_count = telemetry_rollups.error_count + EXCLUDED.error_count;
          `,
    [
      windowStarts,
      servicesId,
      metricsNames,
      counts,
      sums,
      mins,
      maxs,
      errorCounts,
    ]
  );
}