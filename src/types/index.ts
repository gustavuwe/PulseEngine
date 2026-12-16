export enum TelemetryStatus {
  Failed = 0,
  Success = 1,
}

export interface EntryPayload {
  service_id: string;
  metric_name: string;
  value: number;
  status: TelemetryStatus;
  timestamp: number;
}

export interface MetricBucket {
  windowStart: number;
  service_id: string;
  metric_name: string;
  count: number;
  sum: number;
  min: number;
  max: number;
  errorCount: number;
}