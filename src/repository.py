from dataclasses import dataclass, field
from datetime import datetime, timedelta
import ipaddress
import json
import logging
from typing import Any, Dict, List, Optional, Sequence

from src.database import Database, db
from src.models import TelemetryPayload

logger = logging.getLogger("cerberus.repository")


@dataclass(frozen=True)
class TelemetryBatchRecord:
    """Immutable DTO representing a validated telemetry event ready for binary COPY."""

    timestamp: datetime
    tenant_id: str
    device_id: str
    temperature: float
    pressure: float
    status: str
    client_ip: str
    stream_msg_id: str
    metadata: Dict[str, Any] = field(default_factory=dict)


class TelemetryRepository:
    """
    Repository pattern isolating database persistence and analytical queries
    for TimescaleDB hypertables.
    """

    def __init__(self, database: Optional[Database] = None) -> None:
        self.db: Database = database or db

    async def insert_telemetry(
        self,
        tenant_id: str,
        payload: TelemetryPayload,
        client_ip: str = "0.0.0.0",
        stream_msg_id: str = "direct-insert",
        metadata: Optional[Dict[str, Any]] = None,
    ) -> None:
        """Inserts a single validated telemetry record idempotently."""
        query = """
        INSERT INTO telemetry (
            timestamp, tenant_id, device_id, temperature, pressure,
            status, client_ip, stream_msg_id, metadata
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7::inet, $8, $9::jsonb)
        ON CONFLICT (tenant_id, device_id, timestamp, stream_msg_id) DO NOTHING;
        """
        effective_metadata = payload.metadata if metadata is None else metadata
        async with self.db.acquire() as conn:
            await conn.execute(
                query,
                payload.timestamp,
                tenant_id,
                payload.device_id,
                payload.temperature,
                payload.pressure,
                payload.status,
                ipaddress.ip_address(client_ip),
                stream_msg_id,
                json.dumps(effective_metadata),
            )
            logger.debug("Persisted telemetry for device %s", payload.device_id)

    async def copy_batch_idempotent(
        self, records: Sequence[TelemetryBatchRecord]
    ) -> int:
        """
        High-throughput, idempotent batch ingestion using PostgreSQL binary COPY.
        Uses a transaction-scoped TEMP table (ON COMMIT DROP) before merging into the
        hypertable with ON CONFLICT DO NOTHING to guarantee exact-once semantics on retries.

        Returns the exact number of newly inserted (non-duplicate) rows.
        """
        if not records:
            return 0

        binary_rows = [
            (
                rec.timestamp,
                rec.tenant_id,
                rec.device_id,
                rec.temperature,
                rec.pressure,
                rec.status,
                ipaddress.ip_address(rec.client_ip),
                rec.stream_msg_id,
                json.dumps(rec.metadata),
            )
            for rec in records
        ]

        columns = [
            "timestamp",
            "tenant_id",
            "device_id",
            "temperature",
            "pressure",
            "status",
            "client_ip",
            "stream_msg_id",
            "metadata",
        ]

        create_temp_sql = """
        CREATE TEMP TABLE _tmp_telemetry_stage (
            LIKE telemetry INCLUDING DEFAULTS
        ) ON COMMIT DROP;
        """

        merge_sql = """
        INSERT INTO telemetry (
            timestamp, tenant_id, device_id, temperature, pressure,
            status, client_ip, stream_msg_id, metadata
        )
        SELECT
            timestamp, tenant_id, device_id, temperature, pressure,
            status, client_ip, stream_msg_id, metadata
        FROM _tmp_telemetry_stage
        ON CONFLICT (tenant_id, device_id, timestamp, stream_msg_id) DO NOTHING;
        """

        async with self.db.acquire() as conn:
            async with conn.transaction():
                await conn.execute(create_temp_sql)
                await conn.copy_records_to_table(
                    "_tmp_telemetry_stage",
                    records=binary_rows,
                    columns=columns,
                )
                status_tag: str = await conn.execute(merge_sql)

        inserted_count = int(status_tag.split()[-1])
        logger.info(
            "Binary COPY batch completed: %d/%d new records persisted",
            inserted_count,
            len(records),
        )
        return inserted_count

    async def get_latest_metrics(
        self, tenant_id: str, device_id: str, limit: int = 10
    ) -> List[Dict[str, Any]]:
        """Queries the most recent telemetry readings using the composite B-Tree index."""
        query = """
        SELECT timestamp, tenant_id, device_id, temperature, pressure, status, metadata
        FROM telemetry
        WHERE tenant_id = $1 AND device_id = $2
        ORDER BY timestamp DESC
        LIMIT $3;
        """
        async with self.db.acquire() as conn:
            rows = await conn.fetch(query, tenant_id, device_id, limit)
            return [dict(row) for row in rows]

    async def detect_thermal_spikes(
        self,
        tenant_id: str,
        device_id: str,
        lookback_minutes: int = 60,
        min_rate_c_per_sec: float = 2.0,
    ) -> List[Dict[str, Any]]:
        """
        Analytical Query #1: Computes thermal rate-of-change (dT/dt) using LAG()
        and filters isolated single-point sensor glitches using LEAD().
        """
        query = """
        WITH sensor_kinematics AS (
            SELECT
                timestamp,
                tenant_id,
                device_id,
                temperature,
                LAG(temperature) OVER w AS prev_temp,
                LAG(timestamp) OVER w AS prev_ts,
                LEAD(temperature) OVER w AS next_temp
            FROM telemetry
            WHERE tenant_id = $1
              AND device_id = $2
              AND timestamp >= NOW() - $3::interval
            WINDOW w AS (PARTITION BY tenant_id, device_id ORDER BY timestamp ASC)
        ),
        rates AS (
            SELECT
                timestamp,
                tenant_id,
                device_id,
                temperature,
                prev_temp,
                next_temp,
                EXTRACT(EPOCH FROM (timestamp - prev_ts)) AS delta_seconds,
                CASE
                    WHEN prev_ts IS NOT NULL AND EXTRACT(EPOCH FROM (timestamp - prev_ts)) > 0
                    THEN (temperature - prev_temp) / EXTRACT(EPOCH FROM (timestamp - prev_ts))
                    ELSE 0.0
                END AS rate_c_per_sec
            FROM sensor_kinematics
        )
        SELECT
            timestamp,
            tenant_id,
            device_id,
            temperature,
            prev_temp,
            next_temp,
            ROUND(rate_c_per_sec::numeric, 4)::float AS rate_c_per_sec
        FROM rates
        WHERE ABS(rate_c_per_sec) >= $4
          AND next_temp IS NOT NULL
          AND ABS(next_temp - prev_temp) >= ($4 * delta_seconds * 0.5)
        ORDER BY timestamp DESC;
        """
        lookback = timedelta(minutes=lookback_minutes)
        async with self.db.acquire() as conn:
            rows = await conn.fetch(
                query, tenant_id, device_id, lookback, min_rate_c_per_sec
            )
            return [dict(row) for row in rows]

    async def detect_rolling_zscore_anomalies(
        self,
        tenant_id: str,
        device_id: str,
        lookback_minutes: int = 120,
        z_threshold: float = 3.0,
    ) -> List[Dict[str, Any]]:
        """
        Analytical Query #2: Computes a 15-minute time-based rolling Z-score
        using window frames (RANGE BETWEEN INTERVAL '15 minutes' PRECEDING)
        to detect statistical sensor drift without GROUP BY.
        """
        query = """
        WITH rolling_stats AS (
            SELECT
                timestamp,
                tenant_id,
                device_id,
                temperature,
                AVG(temperature) OVER w AS rolling_mean,
                STDDEV_SAMP(temperature) OVER w AS rolling_stddev,
                COUNT(*) OVER w AS sample_count
            FROM telemetry
            WHERE tenant_id = $1
              AND device_id = $2
              AND timestamp >= NOW() - $3::interval
            WINDOW w AS (
                PARTITION BY tenant_id, device_id
                ORDER BY timestamp ASC
                RANGE BETWEEN INTERVAL '15 minutes' PRECEDING AND CURRENT ROW
                EXCLUDE CURRENT ROW
            )
        )
        SELECT
            timestamp,
            tenant_id,
            device_id,
            temperature,
            ROUND(rolling_mean::numeric, 3)::float AS rolling_mean,
            ROUND(rolling_stddev::numeric, 3)::float AS rolling_stddev,
            ROUND(
                ((temperature - rolling_mean) / NULLIF(rolling_stddev, 0.0))::numeric,
                3
            )::float AS z_score
        FROM rolling_stats
        WHERE sample_count >= 5
          AND rolling_stddev > 0.0
          AND ABS((temperature - rolling_mean) / rolling_stddev) >= $4
        ORDER BY timestamp DESC;
        """
        lookback = timedelta(minutes=lookback_minutes)
        async with self.db.acquire() as conn:
            rows = await conn.fetch(query, tenant_id, device_id, lookback, z_threshold)
            return [dict(row) for row in rows]
