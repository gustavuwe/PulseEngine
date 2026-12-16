import { pool } from "../../config/db.js";
import { redis } from "../../config/redis.js";
import type { EntryPayload } from "../../types/index.js";

try {
  await pool.query(
    `
    CREATE TABLE IF NOT EXISTS telemetry_events (
      id BIGSERIAL PRIMARY KEY,
      service_id TEXT NOT NULL,
      metric_name TEXT NOT NULL,
      value DOUBLE PRECISION NOT NULL,
      status INTEGER NOT NULL,
      timestamp BIGINT NOT NULL
    );

    CREATE INDEX IF NOT EXISTS idx_telemetry_service_ts
    ON telemetry_events (service, ts);
  `
);

  await redis.xgroup("CREATE", "stream:telemetry:engine", "group:workers", "$", "MKSTREAM");
} catch (err) {
  if (!(err instanceof Error && err.message.includes("BUSYGROUP"))) {
    throw err;
  }
}

let running = true;

const shutdown = () => {
  running = false;
};

process.on("SIGINT", shutdown);
process.on("SIGTERM", shutdown);

let data;

while (running) {
  data = await redis.xreadgroup(
    "GROUP",
    "group:workers",
    "worker-1",
    "COUNT",
    200,
    "BLOCK",
    2000,
    "STREAMS",
    "stream:telemetry:engine",
    ">"
  );

  if (data) {
    const ids = data.flatMap(([, entries]) => entries.map(([id]) => id));
    console.log(ids)
    const entries: EntryPayload[] = [];

    for (const stream of data) {
      const messages = stream[1];

      for (const message of messages) {
        const fields = message[1];
        const obj: Record<string, string> = {};

        if (fields == null) continue;

        for (let i = 0; i < fields.length; i += 2) {
          const key = fields[i];
          const value = fields[i + 1];
          obj[key] = value;
        }

        entries.push({
          service_id: obj.service_id,
          metric_name: obj.metric_name,
          value: Number(obj.value),
          status: Number(obj.status),
          timestamp: Number(obj.timestamp)
        })
      };

      const services_id: string[] = [];
      const metrics_names: string[] = [];
      const values: number[] = [];
      const status: number[] = [];
      const timestamps: number[] = [];

      for (const e of entries) {
        services_id.push(e.service_id);
        metrics_names.push(e.metric_name);
        values.push(e.value);
        status.push(e.status);
        timestamps.push(e.timestamp);
      };
    }

    await pool.query(
      `
      INSERT INTO telemetry_events (service_id, metric_name, value, status, timestamp)
      SELECT * FROM UNNEST (
        $1::text[],
        $2::text[],
        $3::float8[],
        $4::int[],
        $5::bigint[]
      )
        `
    );

    await redis.xack("stream:telemetry:engine", "group:workers", ...ids);

  }
}

await redis.quit();