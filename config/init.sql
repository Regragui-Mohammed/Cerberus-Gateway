CREATE EXTENSION IF NOT EXISTS timescaledb;

CREATE TABLE IF NOT EXISTS telemetry (
    timestamp       TIMESTAMPTZ         NOT NULL,
    tenant_id       VARCHAR(64)         NOT NULL,
    device_id       VARCHAR(64)         NOT NULL,
    temperature     DOUBLE PRECISION    NOT NULL CHECK (temperature BETWEEN -50.0 AND 150.0),
    pressure        DOUBLE PRECISION    NOT NULL CHECK (pressure BETWEEN 300.0 AND 1100.0),
    status          VARCHAR(16)         NOT NULL CHECK (status IN ('OK', 'WARNING', 'CRITICAL')),
    client_ip       INET                NOT NULL,
    stream_msg_id   VARCHAR(32)         NOT NULL,
    ingested_at     TIMESTAMPTZ         NOT NULL DEFAULT NOW(),
    metadata        JSONB               NOT NULL DEFAULT '{}'::jsonb
);

-- Partitionnement en chunks de 1 jour pour garder les index actifs en RAM
SELECT create_hypertable(
    'telemetry',
    'timestamp',
    chunk_time_interval => INTERVAL '1 day',
    if_not_exists => TRUE
);

-- 1. Composite B-Tree pour les lectures time-series par tenant et capteur
CREATE INDEX IF NOT EXISTS idx_telemetry_tenant_device_ts
    ON telemetry (tenant_id, device_id, timestamp DESC);

-- 2. Unique B-Tree pour garantir l'idempotence lors des retries Redis Stream
CREATE UNIQUE INDEX IF NOT EXISTS uq_telemetry_stream_dedup
    ON telemetry (tenant_id, device_id, timestamp, stream_msg_id);

-- 3. Partial Covering B-Tree pour isoler les alertes (Index-Only Scan)
CREATE INDEX IF NOT EXISTS idx_telemetry_alerts_partial
    ON telemetry (tenant_id, timestamp DESC)
    INCLUDE (device_id, temperature, pressure, status)
    WHERE status IN ('WARNING', 'CRITICAL');

-- 4. GIN Index (jsonb_path_ops) pour les requêtes de containment (@>) sur metadata
CREATE INDEX IF NOT EXISTS idx_telemetry_metadata_gin
    ON telemetry USING GIN (metadata jsonb_path_ops);

-- 5. Compression colonnaire native TimescaleDB pour les chunks > 7 jours
ALTER TABLE telemetry SET (
    timescaledb.compress,
    timescaledb.compress_segmentby = 'tenant_id, device_id',
    timescaledb.compress_orderby = 'timestamp DESC'
);

SELECT add_compression_policy('telemetry', INTERVAL '7 days', if_not_exists => TRUE);
