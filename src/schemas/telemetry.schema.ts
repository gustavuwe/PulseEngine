import Type, { type Static } from "typebox";

export enum TelemetryStatus {
  Failed = 0,
  Success = 1,
}

export const TelemetrySchema = Type.Object({
  service_id: Type.String(),
  metric_name: Type.String(),
  value: Type.Number(),
  status: Type.Enum(TelemetryStatus),
  timestamp: Type.Integer()
})

export type TelemetryDTO = Static<typeof TelemetrySchema>
