from typing import AsyncGenerator

import httpx
import pytest_asyncio
from redis.asyncio import Redis
from starlette.testclient import TestClient

from src.dashboard_api import DEFAULT_STREAM_KEY, create_app
from src.database import Database

TEST_TENANT = "Tenant_Dashboard_Test"


@pytest_asyncio.fixture
async def redis_client() -> AsyncGenerator[Redis, None]:
    client = Redis.from_url("redis://127.0.0.1:6379", decode_responses=True)
    yield client
    # Clean up any test entries left in stream or rate-limit keys
    entries = await client.xrange(DEFAULT_STREAM_KEY, "-", "+")
    if entries:
        test_ids = [
            msg_id
            for msg_id, fields in entries
            if isinstance(msg_id, str)
            and isinstance(fields, dict)
            and fields.get("tenant_id") == TEST_TENANT
        ]
        if test_ids:
            await client.xdel(DEFAULT_STREAM_KEY, *test_ids)
    await client.delete(f"cerberus:ratelimit:{TEST_TENANT}")
    await client.aclose()


@pytest_asyncio.fixture
async def test_db() -> AsyncGenerator[Database, None]:
    database = Database(min_size=1, max_size=5)
    await database.connect()
    async with database.acquire() as conn:
        await conn.execute("DELETE FROM public.telemetry WHERE tenant_id = $1;", TEST_TENANT)
    yield database
    async with database.acquire() as conn:
        await conn.execute("DELETE FROM public.telemetry WHERE tenant_id = $1;", TEST_TENANT)
    await database.disconnect()


async def test_dashboard_index_serves_html(test_db: Database, redis_client: Redis) -> None:
    app = create_app(database=test_db, redis_client=redis_client)
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
        resp = await client.get("/")
    assert resp.status_code == 200
    assert "text/html" in resp.headers["content-type"]
    assert "CERBERUS CYBER-SOC" in resp.text


async def test_dashboard_overview_and_recent_telemetry(
    test_db: Database, redis_client: Redis
) -> None:
    app = create_app(database=test_db, redis_client=redis_client)
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
        ov_resp = await client.get("/api/overview")
        assert ov_resp.status_code == 200
        ov = ov_resp.json()
        assert "timescaledb" in ov
        assert "redis" in ov
        assert "dlq" in ov
        assert "lakehouse" in ov
        assert ov["timescaledb"]["total_events"] >= 0

        rec_resp = await client.get("/api/telemetry/recent?limit=10")
        assert rec_resp.status_code == 200
        rec = rec_resp.json()
        assert "records" in rec
        assert isinstance(rec["records"], list)


async def test_dashboard_simulate_burst_and_anomalies(
    test_db: Database, redis_client: Redis
) -> None:
    app = create_app(database=test_db, redis_client=redis_client)
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
        burst_resp = await client.post(
            "/api/actions/simulate-burst",
            json={
                "tenant_id": TEST_TENANT,
                "device_id": "SENSOR-DASH-01",
                "count": 10,
                "inject_spike": True,
                "auto_flush_worker": True,
            },
        )
        assert burst_resp.status_code == 200
        burst_data = burst_resp.json()
        assert burst_data["published_count"] == 10
        assert burst_data["flushed_count"] >= 10

        anom_resp = await client.get(
            "/api/anomalies",
            params={
                "tenant_id": TEST_TENANT,
                "device_id": "SENSOR-DASH-01",
                "lookback_minutes": 60,
                "z_threshold": 3.0,
                "min_rate_c_per_sec": 2.0,
            },
        )
        assert anom_resp.status_code == 200
        anom = anom_resp.json()
        assert len(anom["zscore_anomalies"]) >= 1
        assert any(abs(item["z_score"]) >= 3.0 for item in anom["zscore_anomalies"])
        assert len(anom["thermal_spikes"]) >= 1
        assert any(item["rate_c_per_sec"] >= 2.0 for item in anom["thermal_spikes"])


async def test_dashboard_dlq_and_lakehouse_endpoints(
    test_db: Database, redis_client: Redis
) -> None:
    app = create_app(database=test_db, redis_client=redis_client)
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
        dlq_resp = await client.get("/api/dlq?limit=25")
        assert dlq_resp.status_code == 200
        dlq_data = dlq_resp.json()
        assert "entries" in dlq_data
        assert isinstance(dlq_data["entries"], list)

        lh_resp = await client.get("/api/lakehouse")
        assert lh_resp.status_code == 200
        lh_data = lh_resp.json()
        assert "marts" in lh_data
        assert "parquet_files" in lh_data
        assert "dvc" in lh_data


def test_dashboard_websocket_live_tick() -> None:
    app = create_app()
    with TestClient(app) as client:
        with client.websocket_connect("/ws/live") as ws:
            msg = ws.receive_json()
            assert msg["type"] == "tick"
            assert "overview" in msg
            assert "recent" in msg
            assert "timescaledb" in msg["overview"]
