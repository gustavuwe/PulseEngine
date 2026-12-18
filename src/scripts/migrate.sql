DROP TABLE IF EXISTS telemetry_rollups CASCADE;

CREATE TABLE telemetry_rollups (
  id BIGSERIAL,
  window_start BIGINT NOT NULL,
  service_id TEXT NOT NULL,
  metric_name TEXT NOT NULL,
  event_count INTEGER NOT NULL,
  value_sum FLOAT NOT NULL,
  value_min FLOAT NOT NULL,
  value_max FLOAT NOT NULL,
  error_count INTEGER NOT NULL,

  PRIMARY KEY (window_start, id),
  UNIQUE (window_start, service_id, metric_name)
) PARTITION BY RANGE (window_start);

CREATE INDEX idx_telemetry_rollups_service_ts
ON telemetry_rollups (service_id, window_start DESC);

CREATE TABLE telemetry_rollups_12_16
    PARTITION OF telemetry_rollups
    FOR VALUES FROM (1797379200000) TO (1797465600000);

CREATE TABLE telemetry_rollups_12_17
    PARTITION OF telemetry_rollups
    FOR VALUES FROM (1797465600000) TO (1797552000000);

CREATE TABLE telemetry_rollups_12_18
    PARTITION OF telemetry_rollups
    FOR VALUES FROM (1797552000000) TO (1797638400000);

CREATE TABLE telemetry_rollups_12_19
    PARTITION OF telemetry_rollups
    FOR VALUES FROM (1797638400000) TO (1797724800000);

CREATE TABLE telemetry_rollups_12_20
    PARTITION OF telemetry_rollups
    FOR VALUES FROM (1797724800000) TO (1797811200000);

CREATE TABLE telemetry_rollups_default
    PARTITION OF telemetry_rollups DEFAULT;