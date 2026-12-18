import path from "node:path";
import * as grpc from "@grpc/grpc-js";
import * as protoLoader from "@grpc/proto-loader";
import PG from "pg";
import { pool } from "../config/db.js";

const PROTO_PATH = path.resolve(process.cwd(), "proto/metrics.proto");

const packageDefinition = protoLoader.loadSync(PROTO_PATH, {
  keepCase: true,
  longs: Number,
  enums: String,
  defaults: true,
  oneofs: true,
});

const metricsProto = grpc.loadPackageDefinition(packageDefinition)
  .metrics as any;

async function getMetrics(
  call: grpc.ServerUnaryCall<any, any>,
  callback: grpc.sendUnaryData<any>
) {
  const { service_id, start_time, end_time } = call.request;

  try {
    // TODO (na unha):
    // 1. Validar se service_id existe e se start_time <= end_time
    // 2. Rodar a query agregada no pool:
    //    SELECT COALESCE(SUM(value_sum) / NULLIF(SUM(event_count), 0), 0) AS average_value,
    //           COALESCE(SUM(event_count), 0) AS total_events
    //    FROM telemetry_rollups
    //    WHERE service_id = $1 AND window_start BETWEEN $2 AND $3
    // 3. Retornar via callback(null, { average_value, total_events })

    // 1.

    if (!service_id || typeof service_id !== "string") {
      callback({
        code: grpc.status.INVALID_ARGUMENT,
        message: "service_id is required",
      });
      return;
    }

    if (start_time > end_time) {
      callback({
        code: grpc.status.INVALID_ARGUMENT,
        message: "start_time must be <= end_time",
      });
      return;
    }

    const result = await pool.query("SELECT COALESCE(SUM(value_sum) / NULLIF(SUM(event_count), 0), 0) AS average_value, COALESCE(SUM(event_count), 0) AS total_events FROM telemetry_rollups WHERE service_id = $1 AND window_start BETWEEN $2 AND $3", [service_id, start_time, end_time])

    const { average_value, total_events } = result.rows[0];
    
    callback(null, { average_value: Number(average_value), total_events: Number(total_events) });
  } catch (err) {
    console.error("Erro em GetMetrics:", err);
    callback({
      code: grpc.status.INTERNAL,
      message: "Erro ao consultar métricas no banco de dados",
    });
  }
}

export function startGrpcServer(port = process.env.GRPC_PORT ?? "50051") {
  const server = new grpc.Server();
  server.addService(metricsProto.MetricsService.service, {
    GetMetrics: getMetrics,
  });

  server.bindAsync(
    `0.0.0.0:${port}`,
    grpc.ServerCredentials.createInsecure(),
    (err, boundPort) => {
      if (err) {
        console.error("Falha ao subir servidor gRPC:", err);
        process.exit(1);
      }
      console.log(`gRPC server rodando na porta ${boundPort}`);
    }
  );

  return server;
}

startGrpcServer();