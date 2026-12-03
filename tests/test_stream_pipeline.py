import asyncio
from datetime import datetime, timedelta, timezone
from typing import Any, AsyncGenerator

import pytest_asyncio
from redis.asyncio import Redis

from src.database import Database
from src.models import TelemetryPayload
from src.repository import TelemetryRepository
from src.stream_buffer import RedisStreamBuffer
from src.worker import TelemetryWorker

TEST_STREAM = "cerberus:test:telemetry:stream"
TEST_GROUP = "cerberus_test_pg_workers"
TEST_TENANT = "Tenant_Stream_Test"


@pytest_asyncio.fixture
async def redis_client() -> AsyncGenerator[Redis, None]:
    client = Redis.from_url("redis://127.0.0.1:6379", decode_responses=True)
    await client.delete(TEST_STREAM)
    yield client
    await client.delete(TEST_STREAM)
    await client.aclose()


@pytest_asyncio.fixture
async def test_db() -> AsyncGenerator[Database, None]:
    database = Database(min_size=1, max_size=5)
    await database.connect()
    async with database.acquire() as conn:
        await conn.execute("DELETE FROM telemetry WHERE tenant_id = $1;", TEST_TENANT)
    yield database
    async with database.acquire() as conn:
        await conn.execute("DELETE FROM telemetry WHERE tenant_id = $1;", TEST_TENANT)
    await database.disconnect()


async def test_stream_buffer_and_worker_batch_flush(
    redis_client: Redis, test_db: Database
) -> None:
    buffer = RedisStreamBuffer(redis_client=redis_client, stream_key=TEST_STREAM)
    repo = TelemetryRepository(test_db)
    worker = TelemetryWorker(
        redis_client=redis_client,
        repository=repo,
        stream_key=TEST_STREAM,
        group_name=TEST_GROUP,
        consumer_name="worker-test-01",
        block_ms=100,
    )
    await worker.ensure_consumer_group()

    base_ts = datetime.now(timezone.utc)
    for i in range(2):
        payload = TelemetryPayload(
            device_id="SENSOR-STREAM-01",
            timestamp=base_ts + timedelta(seconds=i),
            temperature=25.0 + i,
            pressure=1013.0,
            status="OK",
        )
        msg_id = await buffer.publish_validated(TEST_TENANT, "10.0.0.15", payload)
        assert "-" in msg_id

    flushed = await worker.process_once()
    assert flushed == 2

    pending_info = await redis_client.xpending(TEST_STREAM, TEST_GROUP)
    assert pending_info["pending"] == 0

    rows = await repo.get_latest_metrics(TEST_TENANT, "SENSOR-STREAM-01", limit=5)
    assert len(rows) == 2


async def test_worker_crash_recovery_xautoclaim_and_idempotency(
    redis_client: Redis, test_db: Database
) -> None:
    buffer = RedisStreamBuffer(redis_client=redis_client, stream_key=TEST_STREAM)
    repo = TelemetryRepository(test_db)

    survivor_worker = TelemetryWorker(
        redis_client=redis_client,
        repository=repo,
        stream_key=TEST_STREAM,
        group_name=TEST_GROUP,
        consumer_name="worker-alive",
        block_ms=100,
        claim_idle_ms=20,
    )
    await survivor_worker.ensure_consumer_group()

    payload = TelemetryPayload(
        device_id="SENSOR-CRASH-01",
        timestamp=datetime.now(timezone.utc),
        temperature=42.5,
        pressure=1008.2,
        status="WARNING",
    )
    await buffer.publish_validated(TEST_TENANT, "10.0.0.99", payload)

    # Simulate a worker reading the batch via XREADGROUP and crashing before XACK
    raw_read: Any = await redis_client.xreadgroup(
        groupname=TEST_GROUP,
        consumername="worker-crashed",
        streams={TEST_STREAM: ">"},
        count=10,
    )
    assert len(raw_read[0][1]) == 1

    # Wait past claim_idle_ms (20ms) so the message becomes eligible for XAUTOCLAIM
    await asyncio.sleep(0.05)

    # Survivor worker reclaims stalled entry from PEL, persists idempotently, and sends XACK
    recovered_count = await survivor_worker.process_once()
    assert recovered_count == 1

    pending_after = await redis_client.xpending(TEST_STREAM, TEST_GROUP)
    assert pending_after["pending"] == 0

    rows = await repo.get_latest_metrics(TEST_TENANT, "SENSOR-CRASH-01", limit=5)
    assert len(rows) == 1
    assert rows[0]["temperature"] == 42.5
