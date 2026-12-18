import http from "node:http";
import { performance } from "node:perf_hooks";

interface LoadTestConfig {
  url: string;
  totalRequests: number;
  warmupRequests: number;
  concurrency: number;
  serviceId: string;
  metrics: string[];
}

const config: LoadTestConfig = {
  url: process.env.API_URL ?? "http://127.0.0.1:3000/api/v1/telemetry",
  totalRequests: Number(process.env.TOTAL_REQUESTS ?? 5000),
  warmupRequests: Number(process.env.WARMUP_REQUESTS ?? 1000),
  concurrency: Number(process.env.CONCURRENCY ?? 100),
  serviceId: process.env.SERVICE_ID ?? "auth",
  metrics: ["latency_ms", "cpu_usage", "memory_mb"],
};

const target = new URL(config.url);
const agent = new http.Agent({
  keepAlive: true,
  maxSockets: config.concurrency,
});

function sendTelemetry(payload: string): Promise<{ statusCode: number; latencyMs: number }> {
  return new Promise((resolve, reject) => {
    const start = performance.now();

    const req = http.request(
      {
        hostname: target.hostname,
        port: target.port || 80,
        path: target.pathname + target.search,
        method: "POST",
        agent,
        headers: {
          "content-type": "application/json",
          "content-length": Buffer.byteLength(payload),
        },
      },
      (res) => {
        res.resume();
        res.on("end", () => {
          resolve({
            statusCode: res.statusCode ?? 0,
            latencyMs: performance.now() - start,
          });
        });
      }
    );

    req.on("error", reject);
    req.write(payload);
    req.end();
  });
}

function percentile(sorted: number[], p: number): number {
  if (sorted.length === 0) return 0;
  const idx = Math.ceil((p / 100) * sorted.length) - 1;
  return sorted[Math.max(0, Math.min(idx, sorted.length - 1))];
}

async function run() {
  const latencies: number[] = [];
  let accepted = 0;
  let failed = 0;
  let acceptedValueSum = 0;
  let acceptedErrorStatusCount = 0;
  let minTimestamp = Number.POSITIVE_INFINITY;
  let maxTimestamp = 0;
  let nextIndex = 0;

  if (config.warmupRequests > 0) {
    console.log(
      `Aquecendo API (warm-up): ${config.warmupRequests} requests | concorrência=${config.concurrency}...`
    );
    let warmupIndex = 0;
    const warmupWorker = async () => {
      while (true) {
        const i = warmupIndex++;
        if (i >= config.warmupRequests) break;
        const payload = JSON.stringify({
          service_id: "warmup",
          metric_name: config.metrics[i % config.metrics.length],
          value: 10.5,
          status: 1,
          timestamp: Date.now(),
        });
        try {
          await sendTelemetry(payload);
        } catch {
          // ignore warmup errors
        }
      }
    };
    await Promise.all(Array.from({ length: config.concurrency }, () => warmupWorker()));
  }

  console.log(
    `Iniciando load test: ${config.totalRequests} requests | concorrência=${config.concurrency} | service_id=${config.serviceId} | alvo=${config.url}`
  );

  const burstStart = performance.now();

  async function worker() {
    while (true) {
      const i = nextIndex++;
      if (i >= config.totalRequests) break;

      const value = Number((10 + (i % 90) + 0.5).toFixed(2));
      const status = i % 20 === 0 ? 0 : 1;
      const timestamp = Date.now();
      const metricName = config.metrics[i % config.metrics.length];

      const payload = JSON.stringify({
        service_id: config.serviceId,
        metric_name: metricName,
        value,
        status,
        timestamp,
      });

      try {
        const res = await sendTelemetry(payload);
        latencies.push(res.latencyMs);

        if (res.statusCode === 202) {
          accepted++;
          acceptedValueSum += value;
          if (status === 0) acceptedErrorStatusCount++;
          if (timestamp < minTimestamp) minTimestamp = timestamp;
          if (timestamp > maxTimestamp) maxTimestamp = timestamp;
        } else {
          failed++;
        }
      } catch {
        failed++;
      }
    }
  }

  const workers = Array.from({ length: config.concurrency }, () => worker());
  await Promise.all(workers);

  const totalDurationMs = performance.now() - burstStart;
  agent.destroy();

  latencies.sort((a, b) => a - b);
  const avgLatency =
    latencies.length > 0
      ? latencies.reduce((acc, v) => acc + v, 0) / latencies.length
      : 0;
  const throughput = config.totalRequests / (totalDurationMs / 1000);
  const acceptedRate = (accepted / config.totalRequests) * 100;
  const expectedAverage = accepted > 0 ? acceptedValueSum / accepted : 0;

  console.log("\n=== Resultado do Load Test ===");
  console.log(`Total enviado:        ${config.totalRequests}`);
  console.log(`202 Accepted:         ${accepted} (${acceptedRate.toFixed(2)}%)`);
  console.log(`Falhas / outros HTTP: ${failed}`);
  console.log(`Tempo total do burst: ${totalDurationMs.toFixed(2)} ms (${(totalDurationMs / 1000).toFixed(3)} s)`);
  console.log(`Throughput:           ${throughput.toFixed(2)} req/s`);
  console.log(`Latência média:       ${avgLatency.toFixed(2)} ms`);
  console.log(`Latência p50:         ${percentile(latencies, 50).toFixed(2)} ms`);
  console.log(`Latência p95:         ${percentile(latencies, 95).toFixed(2)} ms`);
  console.log(`Latência p99:         ${percentile(latencies, 99).toFixed(2)} ms`);
  console.log(`Latência min / max:   ${(latencies[0] ?? 0).toFixed(2)} ms / ${(latencies[latencies.length - 1] ?? 0).toFixed(2)} ms`);
  console.log("\n=== Referência para Validação E2E (gRPC / Postgres) ===");
  console.log(`service_id:           ${config.serviceId}`);
  console.log(`intervalo (epoch ms): ${minTimestamp} .. ${maxTimestamp}`);
  console.log(`expected_events:      ${accepted}`);
  console.log(`expected_avg_value:   ${expectedAverage.toFixed(6)}`);
  console.log(`expected_errors:      ${acceptedErrorStatusCount}`);
}

run().catch((err) => {
  console.error("Erro fatal no load test:", err);
  process.exit(1);
});
