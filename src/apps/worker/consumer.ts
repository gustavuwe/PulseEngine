import { pool } from "../../config/db.js";
import { redis } from "../../config/redis.js";
import { createTelemetryRollupsTable } from "../../db/createTable.js";
import { saveRollupsPostgres } from "../../db/rollupsRepository.js";
import type { EntryPayload } from "../../types/index.js";
import { BatchFlusher } from "./batch-flusher.js";

const flusher = new BatchFlusher();

try {
  await createTelemetryRollupsTable(pool);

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
    const dataIds = data.flatMap(([, entries]) => entries.map(([id]) => id));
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
    }

    if (entries.length > 0) {
      console.log(`[BATCH]: +${entries.length} acumulated events`);
      flusher.addBatch(entries, dataIds);
    }
  }

  if (flusher.shouldFlush()) {
    const { buckets, ids } = flusher.getPendingBatch();
    console.log("[FLUSH]: FLUSHING BATCHS")

    try {
      await saveRollupsPostgres(pool, buckets)
      if (ids.length > 0) {
        await redis.xack("stream:telemetry:engine", "group:workers", ...ids);
      }
      flusher.clear();
    } catch (err) {
      console.error("[FLUSH] ERROR: ", err);
    }
  }
}

if (flusher.hasPending()) {
  const { buckets, ids } = flusher.getPendingBatch();

  try {
    await saveRollupsPostgres(pool, buckets)
    await redis.xack("stream:telemetry:engine", "group:workers", ...ids);
    flusher.clear();
  } catch (err) {
    console.error("[FLUSH ERROR]: ", err);
  }
}

await redis.quit();
await pool.end();