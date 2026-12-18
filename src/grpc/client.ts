import path from "node:path";
import * as grpc from "@grpc/grpc-js";
import * as protoLoader from "@grpc/proto-loader";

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

const client = new metricsProto.MetricsService(
  "localhost:50051",
  grpc.credentials.createInsecure()
);

const now = Date.now();
const oneHourAgo = now - 60 * 60 * 1000;

client.GetMetrics(
  {
    service_id: "auth",
    start_time: oneHourAgo,
    end_time: now,
  },
  (err: grpc.ServiceError | null, response: any) => {
    if (err) {
      console.error("Erro na chamada gRPC:", err);
      return;
    }
    console.log("Resposta gRPC:", response);
  }
);