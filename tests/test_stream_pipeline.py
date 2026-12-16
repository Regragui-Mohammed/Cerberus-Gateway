import asyncio
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
from typing import Any, AsyncGenerator

import pytest_asyncio
from redis.asyncio import Redis

from src.database import Database
from src.dlq import DeadLetterQueue
from src.models import TelemetryPayload
from src.repository import TelemetryBatchRecord, TelemetryRepository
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
            metadata={"firmware": "v2.4.1", "zone": "A1"},
        )
        msg_id = await buffer.publish_validated(TEST_TENANT, "10.0.0.15", payload)
        assert "-" in msg_id

    flushed = await worker.process_once()
    assert flushed == 2

    pending_info = await redis_client.xpending(TEST_STREAM, TEST_GROUP)
    assert pending_info["pending"] == 0

    rows = await repo.get_latest_metrics(TEST_TENANT, "SENSOR-STREAM-01", limit=5)
    assert len(rows) == 2
    raw_meta = rows[0]["metadata"]
    parsed_meta = json.loads(raw_meta) if isinstance(raw_meta, str) else raw_meta
    assert parsed_meta["firmware"] == "v2.4.1"
    assert parsed_meta["zone"] == "A1"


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


async def test_worker_isolates_poison_pill_to_dlq(
    redis_client: Redis, test_db: Database, tmp_path: Path
) -> None:
    dlq_path = tmp_path / "worker_dlq.jsonl"
    buffer = RedisStreamBuffer(redis_client=redis_client, stream_key=TEST_STREAM)
    repo = TelemetryRepository(test_db)
    worker = TelemetryWorker(
        redis_client=redis_client,
        repository=repo,
        stream_key=TEST_STREAM,
        group_name=TEST_GROUP,
        consumer_name="worker-poison-test",
        block_ms=100,
        dlq=DeadLetterQueue(str(dlq_path)),
    )
    await worker.ensure_consumer_group()

    await redis_client.xadd(
        TEST_STREAM,
        {"tenant_id": TEST_TENANT, "temperature": "CORRUPTED_FLOAT"},
    )
    await redis_client.xadd(
        TEST_STREAM,
        {
            "tenant_id": TEST_TENANT,
            "device_id": "SENSOR-BAD-BOUNDS",
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "temperature": "999.0",
            "pressure": "1013.0",
            "status": "OK",
            "client_ip": "not-an-ip",
            "metadata": "{}",
        },
    )
    valid_payload = TelemetryPayload(
        device_id="SENSOR-VALID-01",
        timestamp=datetime.now(timezone.utc),
        temperature=24.2,
        pressure=1012.5,
        status="OK",
    )
    await buffer.publish_validated(TEST_TENANT, "10.0.0.20", valid_payload)

    processed = await worker.process_once()
    assert processed == 1

    pending_info = await redis_client.xpending(TEST_STREAM, TEST_GROUP)
    assert pending_info["pending"] == 0

    rows = await repo.get_latest_metrics(TEST_TENANT, "SENSOR-VALID-01", limit=5)
    assert len(rows) == 1
    assert rows[0]["temperature"] == 24.2

    assert dlq_path.exists()
    dlq_entries = [json.loads(line) for line in dlq_path.read_text(encoding="utf-8").splitlines()]
    assert len(dlq_entries) == 2
    assert all(entry["tenant_id"] == TEST_TENANT for entry in dlq_entries)
    assert all(entry["error_type"] == "MalformedStreamEntry" for entry in dlq_entries)


async def test_copy_batch_idempotent_deduplicates_duplicates(test_db: Database) -> None:
    repo = TelemetryRepository(test_db)
    base_ts = datetime.now(timezone.utc)

    rec1 = TelemetryBatchRecord(
        timestamp=base_ts,
        tenant_id=TEST_TENANT,
        device_id="SENSOR-DEDUP-01",
        temperature=21.0,
        pressure=1012.0,
        status="OK",
        client_ip="10.0.0.10",
        stream_msg_id="1700000000000-0",
    )
    rec2 = TelemetryBatchRecord(
        timestamp=base_ts + timedelta(seconds=1),
        tenant_id=TEST_TENANT,
        device_id="SENSOR-DEDUP-01",
        temperature=21.5,
        pressure=1012.0,
        status="OK",
        client_ip="10.0.0.10",
        stream_msg_id="1700000000001-0",
    )
    rec3 = TelemetryBatchRecord(
        timestamp=base_ts + timedelta(seconds=2),
        tenant_id=TEST_TENANT,
        device_id="SENSOR-DEDUP-01",
        temperature=22.0,
        pressure=1012.0,
        status="OK",
        client_ip="10.0.0.10",
        stream_msg_id="1700000000002-0",
    )

    assert await repo.copy_batch_idempotent([rec1, rec2]) == 2
    assert await repo.copy_batch_idempotent([rec2, rec3]) == 1


async def test_analytical_queries_thermal_spikes_and_rolling_zscore(
    test_db: Database,
) -> None:
    repo = TelemetryRepository(test_db)
    now = datetime.now(timezone.utc)
    baseline_start = now - timedelta(minutes=6)
    baseline_temps = [21.9, 22.1, 22.0, 22.05, 21.95]

    records = [
        TelemetryBatchRecord(
            timestamp=baseline_start + timedelta(minutes=idx),
            tenant_id=TEST_TENANT,
            device_id="SENSOR-ANOM-01",
            temperature=temp,
            pressure=1013.0,
            status="OK",
            client_ip="10.0.0.30",
            stream_msg_id=f"170000010000{idx}-0",
        )
        for idx, temp in enumerate(baseline_temps)
    ]

    spike_ts = baseline_start + timedelta(minutes=4, seconds=10)
    records.extend([
        TelemetryBatchRecord(
            timestamp=spike_ts,
            tenant_id=TEST_TENANT,
            device_id="SENSOR-ANOM-01",
            temperature=55.0,
            pressure=1013.0,
            status="CRITICAL",
            client_ip="10.0.0.30",
            stream_msg_id="1700000100005-0",
        ),
        TelemetryBatchRecord(
            timestamp=spike_ts + timedelta(seconds=10),
            tenant_id=TEST_TENANT,
            device_id="SENSOR-ANOM-01",
            temperature=56.0,
            pressure=1013.0,
            status="CRITICAL",
            client_ip="10.0.0.30",
            stream_msg_id="1700000100006-0",
        ),
    ])

    inserted = await repo.copy_batch_idempotent(records)
    assert inserted == 7

    z_anomalies = await repo.detect_rolling_zscore_anomalies(
        TEST_TENANT, "SENSOR-ANOM-01", lookback_minutes=30, z_threshold=3.0
    )
    assert len(z_anomalies) >= 1
    assert any(abs(row["z_score"]) >= 3.0 for row in z_anomalies)

    spikes = await repo.detect_thermal_spikes(
        TEST_TENANT, "SENSOR-ANOM-01", lookback_minutes=30, min_rate_c_per_sec=2.0
    )
    assert len(spikes) >= 1
    assert any(row["temperature"] == 55.0 and row["rate_c_per_sec"] >= 2.0 for row in spikes)
