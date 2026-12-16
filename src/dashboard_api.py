import asyncio
from collections import deque
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
import json
import logging
import os
from pathlib import Path
import random
import re
import sys
from typing import Any, AsyncIterator, Dict, List, Literal, Optional, Tuple

from fastapi import FastAPI, HTTPException, Query, Request, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse
import pyarrow.parquet as pq
from pydantic import BaseModel, Field
from redis.asyncio import Redis
from redis.exceptions import RedisError, ResponseError

from src.database import Database
from src.models import TelemetryPayload
from src.repository import TelemetryRepository
from src.stream_buffer import RedisStreamBuffer, StreamBackpressureError
from src.worker import TelemetryWorker

logger = logging.getLogger("cerberus.dashboard")

DEFAULT_REDIS_URL = os.getenv("REDIS_URL", "redis://127.0.0.1:6379")
DEFAULT_STREAM_KEY = os.getenv("STREAM_KEY", "cerberus:telemetry:stream")
DEFAULT_STREAM_MAXLEN = int(os.getenv("STREAM_MAXLEN", "100000"))
DEFAULT_DLQ_PATH = os.getenv("DLQ_PATH", "logs/dlq.jsonl")
DEFAULT_WORKER_DLQ_PATH = os.getenv("WORKER_DLQ_PATH", "logs/worker_dlq.jsonl")
STATIC_INDEX_PATH = Path(__file__).resolve().parent / "static" / "index.html"
REPO_ROOT = Path(__file__).resolve().parent.parent
ID_REGEX = re.compile(r"^[a-zA-Z0-9_-]{1,64}$")


class SimulateBurstRequest(BaseModel):
    """Payload to trigger a simulated telemetry burst + optional thermal spike."""

    tenant_id: str = Field(default="Tenant_001", pattern=r"^[a-zA-Z0-9_-]{1,64}$")
    device_id: str = Field(default="SENSOR-001", pattern=r"^[a-zA-Z0-9_-]{3,64}$")
    count: int = Field(default=12, ge=1, le=50)
    inject_spike: bool = True
    auto_flush_worker: bool = True


class GdprPurgeRequest(BaseModel):
    """Payload to trigger GDPR Article 17 right-to-erasure purge for a tenant."""

    tenant_id: str = Field(..., pattern=r"^[a-zA-Z0-9_-]{1,64}$")


def _parse_metadata(raw: Any) -> Dict[str, Any]:
    if isinstance(raw, dict):
        return dict(raw)
    if isinstance(raw, str):
        try:
            parsed = json.loads(raw)
            return dict(parsed) if isinstance(parsed, dict) else {}
        except json.JSONDecodeError:
            return {}
    return {}


def _count_jsonl_lines(path: Path) -> int:
    if not path.exists():
        return 0
    count = 0
    with path.open("r", encoding="utf-8") as f:
        for line in f:
            if line.strip():
                count += 1
    return count


def _read_recent_dlq_entries(limit: int) -> List[Dict[str, Any]]:
    combined: List[Dict[str, Any]] = []
    sources: Tuple[Tuple[str, Path], ...] = (
        ("EDGE_GATEWAY", Path(DEFAULT_DLQ_PATH)),
        ("STREAM_WORKER", Path(DEFAULT_WORKER_DLQ_PATH)),
    )
    for source_label, file_path in sources:
        if not file_path.exists():
            continue
        tail_lines: deque[str] = deque(maxlen=limit)
        with file_path.open("r", encoding="utf-8") as f:
            for line in f:
                stripped = line.strip()
                if stripped:
                    tail_lines.append(stripped)
        for raw_line in tail_lines:
            try:
                entry = json.loads(raw_line)
                if isinstance(entry, dict):
                    entry["source"] = source_label
                    combined.append(entry)
            except json.JSONDecodeError:
                continue

    combined.sort(key=lambda item: str(item.get("timestamp", "")), reverse=True)
    return combined[:limit]


def _scan_parquet_snapshots() -> Dict[str, Any]:
    snapshots_root = REPO_ROOT / "data" / "snapshots"
    files_info: List[Dict[str, Any]] = []
    total_bytes = 0

    if snapshots_root.exists():
        for parquet_path in sorted(snapshots_root.glob("**/*.parquet")):
            try:
                stat = parquet_path.stat()
                total_bytes += stat.st_size
                meta = pq.read_metadata(parquet_path)
                codec = "UNKNOWN"
                if meta.num_row_groups > 0 and meta.num_columns > 0:
                    codec = str(meta.row_group(0).column(0).compression)

                dt_part = ""
                tenant_part = ""
                for part in parquet_path.parts:
                    if part.startswith("dt="):
                        dt_part = part[3:]
                    elif part.startswith("tenant=") and part.endswith(".parquet"):
                        tenant_part = part[7:-8]

                files_info.append(
                    {
                        "path": str(parquet_path.relative_to(REPO_ROOT)),
                        "partition_date": dt_part,
                        "tenant_id": tenant_part,
                        "num_rows": int(meta.num_rows),
                        "num_row_groups": int(meta.num_row_groups),
                        "compression": codec,
                        "size_bytes": int(stat.st_size),
                    }
                )
            except Exception as exc:
                logger.warning("Failed reading Parquet metadata for %s: %s", parquet_path, exc)

    dvc_md5: Optional[str] = None
    dvc_size: Optional[int] = None
    dvc_nfiles: Optional[int] = None
    dvc_file = REPO_ROOT / "data" / "snapshots.dvc"
    if dvc_file.exists():
        for line in dvc_file.read_text(encoding="utf-8").splitlines():
            s = line.strip()
            if s.startswith("- md5:"):
                dvc_md5 = s.split(":", 1)[1].strip()
            elif s.startswith("size:"):
                try:
                    dvc_size = int(s.split(":", 1)[1].strip())
                except ValueError:
                    pass
            elif s.startswith("nfiles:"):
                try:
                    dvc_nfiles = int(s.split(":", 1)[1].strip())
                except ValueError:
                    pass

    return {
        "parquet_files": files_info,
        "parquet_files_count": len(files_info),
        "parquet_total_bytes": total_bytes,
        "dvc": {
            "md5": dvc_md5,
            "tracked_size_bytes": dvc_size,
            "tracked_nfiles": dvc_nfiles,
        },
    }


def _scan_lakehouse_summary() -> Tuple[int, int]:
    snapshots_root = REPO_ROOT / "data" / "snapshots"
    if not snapshots_root.exists():
        return 0, 0
    count = 0
    total_bytes = 0
    for parquet_path in snapshots_root.glob("**/*.parquet"):
        try:
            total_bytes += parquet_path.stat().st_size
            count += 1
        except OSError:
            continue
    return count, total_bytes


async def _collect_overview(db: Database, redis: Redis) -> Dict[str, Any]:
    async with db.acquire() as conn:
        stats_row = await conn.fetchrow(
            """
            SELECT
                COUNT(*) AS total_events,
                COUNT(DISTINCT device_id) FILTER (
                    WHERE timestamp >= NOW() - INTERVAL '15 minutes'
                ) AS active_sensors_15m,
                COUNT(DISTINCT device_id) AS total_devices,
                COUNT(DISTINCT tenant_id) AS total_tenants,
                COUNT(*) FILTER (WHERE status IN ('WARNING', 'CRITICAL')) AS alerts_count
            FROM public.telemetry;
            """
        )
        tenant_rows = await conn.fetch(
            "SELECT DISTINCT tenant_id FROM public.telemetry ORDER BY tenant_id ASC LIMIT 50;"
        )
        device_rows = await conn.fetch(
            """
            SELECT DISTINCT tenant_id, device_id
            FROM public.telemetry
            ORDER BY tenant_id ASC, device_id ASC
            LIMIT 100;
            """
        )
        mart_exists = await conn.fetchval(
            "SELECT to_regclass('analytics.mart_sensor_hourly_features') IS NOT NULL;"
        )
        mart_rows_count = 0
        if mart_exists:
            mart_rows_count = int(
                await conn.fetchval("SELECT COUNT(*) FROM analytics.mart_sensor_hourly_features;")
                or 0
            )

    stream_len = 0
    consumer_groups: List[Dict[str, Any]] = []
    used_mem_human = "0B"
    max_mem_human = "256M"
    rate_limit_buckets: List[Dict[str, Any]] = []

    try:
        stream_len = int(await redis.xlen(DEFAULT_STREAM_KEY))
        try:
            raw_groups = await redis.xinfo_groups(DEFAULT_STREAM_KEY)
            for grp in raw_groups:
                consumer_groups.append(
                    {
                        "name": str(grp.get("name", "")),
                        "consumers": int(grp.get("consumers", 0)),
                        "pending": int(grp.get("pending", 0)),
                        "lag": int(grp.get("lag") or 0),
                    }
                )
        except ResponseError:
            consumer_groups = []

        mem_info = await redis.info("memory")
        used_mem_human = str(mem_info.get("used_memory_human", "0B"))
        max_mem_val = mem_info.get("maxmemory_human")
        if max_mem_val:
            max_mem_human = str(max_mem_val)

        async for key in redis.scan_iter(match="cerberus:ratelimit:*", count=100):
            if len(rate_limit_buckets) >= 25:
                break
            bucket_data = await redis.hgetall(key)
            pttl_ms = await redis.pttl(key)
            tenant_name = str(key).removeprefix("cerberus:ratelimit:")
            tokens_val = float(bucket_data.get("tokens", "0") or 0.0)
            rate_limit_buckets.append(
                {
                    "tenant_id": tenant_name,
                    "tokens_remaining": round(tokens_val, 2),
                    "pttl_ms": int(pttl_ms),
                }
            )
    except RedisError as exc:
        logger.warning("Redis stats unavailable: %s", exc)

    edge_dlq_count, worker_dlq_count, lakehouse_summary = await asyncio.gather(
        asyncio.to_thread(_count_jsonl_lines, Path(DEFAULT_DLQ_PATH)),
        asyncio.to_thread(_count_jsonl_lines, Path(DEFAULT_WORKER_DLQ_PATH)),
        asyncio.to_thread(_scan_lakehouse_summary),
    )

    total_pel_pending = sum(g["pending"] for g in consumer_groups)

    return {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "timescaledb": {
            "total_events": int(stats_row["total_events"]) if stats_row else 0,
            "active_sensors_15m": int(stats_row["active_sensors_15m"]) if stats_row else 0,
            "total_devices": int(stats_row["total_devices"]) if stats_row else 0,
            "total_tenants": int(stats_row["total_tenants"]) if stats_row else 0,
            "alerts_count": int(stats_row["alerts_count"]) if stats_row else 0,
            "tenants": [str(r["tenant_id"]) for r in tenant_rows],
            "devices": [
                {"tenant_id": str(r["tenant_id"]), "device_id": str(r["device_id"])}
                for r in device_rows
            ],
        },
        "redis": {
            "stream_key": DEFAULT_STREAM_KEY,
            "stream_maxlen": DEFAULT_STREAM_MAXLEN,
            "stream_length": stream_len,
            "total_pel_pending": total_pel_pending,
            "consumer_groups": consumer_groups,
            "used_memory_human": used_mem_human,
            "maxmemory_human": max_mem_human,
            "active_rate_limit_buckets": rate_limit_buckets,
            "active_rate_limit_count": len(rate_limit_buckets),
        },
        "dlq": {
            "edge_count": edge_dlq_count,
            "worker_count": worker_dlq_count,
            "total_count": edge_dlq_count + worker_dlq_count,
        },
        "lakehouse": {
            "mart_rows_count": mart_rows_count,
            "parquet_files_count": lakehouse_summary[0],
            "parquet_total_bytes": lakehouse_summary[1],
        },
    }


async def _fetch_recent_telemetry(
    db: Database,
    tenant_id: Optional[str] = None,
    device_id: Optional[str] = None,
    limit: int = 40,
) -> List[Dict[str, Any]]:
    conditions: List[str] = []
    params: List[Any] = []
    if tenant_id:
        params.append(tenant_id)
        conditions.append(f"tenant_id = ${len(params)}")
    if device_id:
        params.append(device_id)
        conditions.append(f"device_id = ${len(params)}")

    where_clause = f"WHERE {' AND '.join(conditions)}" if conditions else ""
    params.append(limit)
    sql = f"""
    SELECT
        timestamp,
        tenant_id,
        device_id,
        temperature,
        pressure,
        status,
        client_ip::text AS client_ip,
        stream_msg_id,
        metadata
    FROM public.telemetry
    {where_clause}
    ORDER BY timestamp DESC
    LIMIT ${len(params)};
    """
    async with db.acquire() as conn:
        rows = await conn.fetch(sql, *params)

    results: List[Dict[str, Any]] = []
    for row in rows:
        results.append(
            {
                "timestamp": row["timestamp"].isoformat(),
                "tenant_id": str(row["tenant_id"]),
                "device_id": str(row["device_id"]),
                "temperature": float(row["temperature"]),
                "pressure": float(row["pressure"]),
                "status": str(row["status"]),
                "client_ip": str(row["client_ip"]),
                "stream_msg_id": str(row["stream_msg_id"]),
                "metadata": _parse_metadata(row["metadata"]),
            }
        )
    return results


async def _run_subprocess(
    cmd: List[str], cwd: Optional[Path] = None, timeout_sec: float = 60.0
) -> Tuple[int, str]:
    proc = await asyncio.create_subprocess_exec(
        *cmd,
        cwd=str(cwd) if cwd else None,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.STDOUT,
    )
    try:
        stdout_bytes, _ = await asyncio.wait_for(proc.communicate(), timeout=timeout_sec)
    except asyncio.TimeoutError:
        proc.kill()
        await proc.wait()
        raise HTTPException(status_code=504, detail=f"Command timed out after {timeout_sec}s")
    return proc.returncode or 0, stdout_bytes.decode("utf-8", errors="replace").strip()


def _validate_identifier(value: Optional[str], name: str) -> Optional[str]:
    if value is None or value == "":
        return None
    if not ID_REGEX.match(value):
        raise HTTPException(status_code=422, detail=f"Invalid {name} format")
    return value


def create_app(
    database: Optional[Database] = None,
    redis_client: Optional[Redis] = None,
) -> FastAPI:
    """Builds the FastAPI Cyber-SOC Control Plane & Serving API application."""
    owns_resources = database is None and redis_client is None

    @asynccontextmanager
    async def lifespan(fastapi_app: FastAPI) -> AsyncIterator[None]:
        if owns_resources:
            db_inst = Database(min_size=2, max_size=10)
            await db_inst.connect()
            redis_inst = Redis.from_url(DEFAULT_REDIS_URL, decode_responses=True)
            fastapi_app.state.db = db_inst
            fastapi_app.state.redis = redis_inst
            try:
                yield
            finally:
                await db_inst.disconnect()
                await redis_inst.aclose()
        else:
            fastapi_app.state.db = database
            fastapi_app.state.redis = redis_client
            yield

    fastapi_app = FastAPI(
        title="Cerberus Gateway — Cyber-SOC & Lakehouse Control Plane",
        description="Real-time observability, SQL window anomaly serving, DLQ forensics, and GDPR governance API.",
        version="2.0.0",
        lifespan=lifespan,
    )
    if not owns_resources:
        fastapi_app.state.db = database
        fastapi_app.state.redis = redis_client

    def get_db(request: Request) -> Database:
        return request.app.state.db  # type: ignore[no-any-return]

    def get_redis(request: Request) -> Redis:
        return request.app.state.redis  # type: ignore[no-any-return]

    @fastapi_app.get("/", response_class=HTMLResponse, include_in_schema=False)
    async def serve_dashboard() -> HTMLResponse:
        if not STATIC_INDEX_PATH.exists():
            raise HTTPException(status_code=404, detail="Dashboard UI not found")
        html_content = await asyncio.to_thread(STATIC_INDEX_PATH.read_text, encoding="utf-8")
        return HTMLResponse(content=html_content)

    @fastapi_app.get("/api/overview")
    async def api_overview(request: Request) -> Dict[str, Any]:
        return await _collect_overview(get_db(request), get_redis(request))

    @fastapi_app.get("/api/telemetry/recent")
    async def api_recent_telemetry(
        request: Request,
        tenant_id: Optional[str] = Query(default=None),
        device_id: Optional[str] = Query(default=None),
        limit: int = Query(default=120, ge=1, le=1000),
    ) -> Dict[str, Any]:
        clean_tenant = _validate_identifier(tenant_id, "tenant_id")
        clean_device = _validate_identifier(device_id, "device_id")
        rows = await _fetch_recent_telemetry(
            get_db(request), tenant_id=clean_tenant, device_id=clean_device, limit=limit
        )
        return {"count": len(rows), "records": rows}

    @fastapi_app.get("/api/anomalies")
    async def api_anomalies(
        request: Request,
        tenant_id: str = Query(default="Tenant_001"),
        device_id: str = Query(default="SENSOR-001"),
        lookback_minutes: int = Query(default=1440, ge=1, le=100800),
        z_threshold: float = Query(default=3.0, ge=0.5, le=20.0),
        min_rate_c_per_sec: float = Query(default=2.0, ge=0.1, le=100.0),
    ) -> Dict[str, Any]:
        clean_tenant = _validate_identifier(tenant_id, "tenant_id") or "Tenant_001"
        clean_device = _validate_identifier(device_id, "device_id") or "SENSOR-001"
        repo = TelemetryRepository(get_db(request))

        spikes_raw, zscores_raw = await asyncio.gather(
            repo.detect_thermal_spikes(
                tenant_id=clean_tenant,
                device_id=clean_device,
                lookback_minutes=lookback_minutes,
                min_rate_c_per_sec=min_rate_c_per_sec,
            ),
            repo.detect_rolling_zscore_anomalies(
                tenant_id=clean_tenant,
                device_id=clean_device,
                lookback_minutes=lookback_minutes,
                z_threshold=z_threshold,
            ),
        )

        thermal_spikes = [
            {**row, "timestamp": row["timestamp"].isoformat()} for row in spikes_raw
        ]
        zscore_anomalies = [
            {**row, "timestamp": row["timestamp"].isoformat()} for row in zscores_raw
        ]
        return {
            "tenant_id": clean_tenant,
            "device_id": clean_device,
            "thermal_spikes": thermal_spikes,
            "zscore_anomalies": zscore_anomalies,
        }

    @fastapi_app.get("/api/dlq")
    async def api_dlq(limit: int = Query(default=50, ge=1, le=200)) -> Dict[str, Any]:
        entries = await asyncio.to_thread(_read_recent_dlq_entries, limit)
        return {"count": len(entries), "entries": entries}

    @fastapi_app.get("/api/lakehouse")
    async def api_lakehouse(request: Request) -> Dict[str, Any]:
        db = get_db(request)
        marts: List[Dict[str, Any]] = []
        async with db.acquire() as conn:
            mart_exists = await conn.fetchval(
                "SELECT to_regclass('analytics.mart_sensor_hourly_features') IS NOT NULL;"
            )
            if mart_exists:
                rows = await conn.fetch(
                    """
                    SELECT
                        tenant_id,
                        device_id,
                        bucket_hour,
                        reading_count,
                        temp_mean,
                        temp_stddev,
                        temp_swing,
                        pressure_mean,
                        pressure_stddev,
                        non_ok_count
                    FROM analytics.mart_sensor_hourly_features
                    ORDER BY bucket_hour DESC, tenant_id ASC, device_id ASC
                    LIMIT 50;
                    """
                )
                for r in rows:
                    t_std: Optional[float] = (
                        round(float(r["temp_stddev"]), 3) if r["temp_stddev"] is not None else None
                    )
                    p_std: Optional[float] = (
                        round(float(r["pressure_stddev"]), 3)
                        if r["pressure_stddev"] is not None
                        else None
                    )
                    marts.append(
                        {
                            "tenant_id": str(r["tenant_id"]),
                            "device_id": str(r["device_id"]),
                            "bucket_hour": r["bucket_hour"].isoformat(),
                            "reading_count": int(r["reading_count"]),
                            "temp_mean": round(float(r["temp_mean"]), 2),
                            "temp_stddev": t_std,
                            "temp_swing": round(float(r["temp_swing"]), 2),
                            "pressure_mean": round(float(r["pressure_mean"]), 2),
                            "pressure_stddev": p_std,
                            "non_ok_count": int(r["non_ok_count"]),
                        }
                    )

        parquet_info = await asyncio.to_thread(_scan_parquet_snapshots)
        return {
            "marts": marts,
            **parquet_info,
        }

    @fastapi_app.post("/api/actions/simulate-burst")
    async def api_simulate_burst(
        request: Request, payload_req: SimulateBurstRequest
    ) -> Dict[str, Any]:
        db = get_db(request)
        redis = get_redis(request)
        buffer = RedisStreamBuffer(
            redis_client=redis, stream_key=DEFAULT_STREAM_KEY, max_len=DEFAULT_STREAM_MAXLEN
        )
        now = datetime.now(timezone.utc)
        published_ids: List[str] = []

        for idx in range(payload_req.count):
            offset_sec = (payload_req.count - idx) * 8
            ts = now - timedelta(seconds=offset_sec)
            is_spike = payload_req.inject_spike and idx >= max(0, payload_req.count - 2)
            status: Literal["OK", "WARNING", "CRITICAL"]
            if is_spike:
                temp = 58.5 if idx == payload_req.count - 2 else 59.2
                status = "CRITICAL"
            else:
                temp = round(22.4 + random.uniform(-0.35, 0.35), 2)
                status = "OK"

            telemetry = TelemetryPayload(
                device_id=payload_req.device_id,
                timestamp=ts,
                temperature=temp,
                pressure=round(1013.2 + random.uniform(-1.0, 1.0), 2),
                status=status,
                metadata={"firmware": "v2.4.1", "zone": "soc-sim"},
            )
            try:
                msg_id = await buffer.publish_validated(
                    tenant_id=payload_req.tenant_id,
                    client_ip="127.0.0.1",
                    payload=telemetry,
                )
            except StreamBackpressureError as exc:
                raise HTTPException(status_code=503, detail=str(exc)) from exc
            published_ids.append(msg_id)

        flushed = 0
        if payload_req.auto_flush_worker:
            worker = TelemetryWorker(
                redis_client=redis,
                repository=TelemetryRepository(db),
                stream_key=DEFAULT_STREAM_KEY,
                block_ms=50,
            )
            await worker.ensure_consumer_group()
            flushed = await worker.process_once()

        return {
            "status": "ok",
            "tenant_id": payload_req.tenant_id,
            "device_id": payload_req.device_id,
            "published_count": len(published_ids),
            "flushed_count": flushed,
            "inject_spike": payload_req.inject_spike,
        }

    @fastapi_app.post("/api/actions/refresh-lakehouse")
    async def api_refresh_lakehouse() -> Dict[str, Any]:
        dbt_bin = str(Path(sys.executable).parent / "dbt")
        dbt_dir = REPO_ROOT / "dbt_cerberus"
        rc1, out1 = await _run_subprocess([dbt_bin, "run", "--profiles-dir", "."], cwd=dbt_dir)
        if rc1 != 0:
            raise HTTPException(status_code=500, detail=f"dbt run failed:\n{out1}")

        export_script = str(REPO_ROOT / "scripts" / "export_dvc_snapshot.py")
        rc2, out2 = await _run_subprocess([sys.executable, export_script], cwd=REPO_ROOT)
        if rc2 != 0:
            raise HTTPException(status_code=500, detail=f"DVC export failed:\n{out2}")

        return {
            "status": "ok",
            "dbt_output": out1,
            "dvc_output": out2,
        }

    @fastapi_app.post("/api/gdpr/purge")
    async def api_gdpr_purge(purge_req: GdprPurgeRequest) -> Dict[str, Any]:
        purge_script = str(REPO_ROOT / "scripts" / "gdpr_purge_tenant.sh")
        rc, output = await _run_subprocess(
            [purge_script, purge_req.tenant_id], cwd=REPO_ROOT, timeout_sec=60.0
        )
        if rc != 0:
            raise HTTPException(status_code=500, detail=f"GDPR purge failed:\n{output}")
        return {
            "status": "purged",
            "tenant_id": purge_req.tenant_id,
            "output": output,
        }

    @fastapi_app.websocket("/ws/live")
    async def websocket_live(websocket: WebSocket) -> None:
        await websocket.accept()
        db: Database = websocket.app.state.db
        redis: Redis = websocket.app.state.redis
        try:
            while True:
                overview, recent = await asyncio.gather(
                    _collect_overview(db, redis),
                    _fetch_recent_telemetry(db, limit=250),
                )
                await websocket.send_json(
                    {
                        "type": "tick",
                        "overview": overview,
                        "recent": recent,
                    }
                )
                await asyncio.sleep(0.5)
        except WebSocketDisconnect:
            logger.debug("Cyber-SOC WebSocket client disconnected cleanly.")

    return fastapi_app


app = create_app()
