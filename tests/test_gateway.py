import asyncio
import json
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from pydantic import ValidationError
from redis.exceptions import RedisError

from src.dlq import DeadLetterQueue
from src.firewall import ActiveDefenseFirewall
from src.limiter import RedisTokenBucketLimiter
from src.main import handle_client
from src.models import TelemetryPayload
from src.stream_buffer import RedisStreamBuffer


# ==========================================
# 1. Pydantic V2 Schema Validation Tests
# ==========================================
def test_telemetry_payload_valid() -> None:
    raw = json.dumps({
        "device_id": "SENSOR-01",
        "timestamp": "2026-11-12T18:00:00Z",
        "temperature": 22.5,
        "pressure": 1013.25,
        "status": "OK",
    })
    payload = TelemetryPayload.model_validate_json(raw)
    assert payload.device_id == "SENSOR-01"
    assert payload.temperature == 22.5
    assert payload.pressure == 1013.25


def test_telemetry_payload_rejects_corrupted_types() -> None:
    bad_raw = json.dumps({
        "device_id": "SENSOR-01",
        "timestamp": "2026-11-12T18:00:00Z",
        "temperature": "HACKED_STRING",
        "pressure": 1013.25,
        "status": "OK",
    })
    with pytest.raises(ValidationError):
        TelemetryPayload.model_validate_json(bad_raw)


def test_telemetry_payload_metadata_valid_and_bounded() -> None:
    raw = json.dumps({
        "device_id": "SENSOR-01",
        "timestamp": "2026-11-12T18:00:00Z",
        "temperature": 22.5,
        "pressure": 1013.25,
        "status": "OK",
        "metadata": {
            "firmware": "v2.4.1",
            "zone": "north",
            "calibrated": True,
            "gain": 1.5,
        },
    })
    payload = TelemetryPayload.model_validate_json(raw)
    assert payload.metadata["firmware"] == "v2.4.1"
    assert payload.metadata["calibrated"] is True

    too_many_keys = {f"k{i}": "val" for i in range(17)}
    over_limit_raw = json.dumps({
        "device_id": "SENSOR-01",
        "timestamp": "2026-11-12T18:00:00Z",
        "temperature": 22.5,
        "pressure": 1013.25,
        "status": "OK",
        "metadata": too_many_keys,
    })
    with pytest.raises(ValidationError):
        TelemetryPayload.model_validate_json(over_limit_raw)


# ==========================================
# 2. Dead-Letter Queue (DLQ) Tests
# ==========================================
async def test_dlq_records_malformed_payload(tmp_path: Path) -> None:
    dlq_file = tmp_path / "test_dlq.jsonl"
    dlq = DeadLetterQueue(str(dlq_file))

    await dlq.record_failure(
        tenant_id="Tenant_001",
        raw_payload='{"bad": "json"}',
        error_type="ValidationError",
        error_details="Field required",
    )

    assert dlq_file.exists()
    lines = dlq_file.read_text(encoding="utf-8").strip().splitlines()
    assert len(lines) == 1

    entry = json.loads(lines[0])
    assert entry["tenant_id"] == "Tenant_001"
    assert entry["error_type"] == "ValidationError"
    assert entry["raw_payload"] == '{"bad": "json"}'


# ==========================================
# 3. Active Defense Kernel Firewall Tests
# ==========================================
async def test_firewall_bans_after_max_strikes() -> None:
    fw = ActiveDefenseFirewall(max_strikes=3, strike_window=60.0, ban_duration="5m", use_sudo=True)
    attacker_ip = "203.0.113.55"

    mock_proc = MagicMock()
    mock_proc.returncode = 0
    mock_proc.communicate = AsyncMock(return_value=(b"", b""))

    with patch("asyncio.create_subprocess_exec", new=AsyncMock(return_value=mock_proc)) as mock_exec:
        # Strikes 1 and 2 should NOT trigger kernel ban yet
        assert await fw.record_violation(attacker_ip, "Bad payload 1") is False
        assert await fw.record_violation(attacker_ip, "Bad payload 2") is False
        mock_exec.assert_not_called()

        # Strike 3 MUST trigger nftables wrapper subprocess
        assert await fw.record_violation(attacker_ip, "Bad payload 3") is True
        mock_exec.assert_called_once_with(
            "sudo",
            "-n",
            "/usr/local/bin/cerberus-ban",
            attacker_ip,
            "5m",
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )


async def test_firewall_uses_direct_exec_with_cap_net_admin() -> None:
    fw = ActiveDefenseFirewall(max_strikes=1, strike_window=60.0, ban_duration="5m", use_sudo=False)
    attacker_ip = "203.0.113.77"

    mock_proc = MagicMock()
    mock_proc.returncode = 0
    mock_proc.communicate = AsyncMock(return_value=(b"", b""))

    with patch("asyncio.create_subprocess_exec", new=AsyncMock(return_value=mock_proc)) as mock_exec:
        assert await fw.record_violation(attacker_ip, "Bad payload") is True
        mock_exec.assert_called_once_with(
            "/usr/local/bin/cerberus-ban",
            attacker_ip,
            "5m",
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )


async def test_firewall_ignores_protected_ips() -> None:
    fw = ActiveDefenseFirewall(max_strikes=1, protected_ips={"10.0.0.1"})

    with patch("asyncio.create_subprocess_exec", new=AsyncMock()) as mock_exec:
        banned = await fw.record_violation("10.0.0.1", "Admin typo")
        assert banned is False
        mock_exec.assert_not_called()


# ==========================================
# 4. Gateway Fail-Closed Backpressure Tests
# ==========================================
async def test_handle_client_fails_closed_on_redis_error(tmp_path: Path) -> None:
    reader = MagicMock(spec=asyncio.StreamReader)
    writer = MagicMock(spec=asyncio.StreamWriter)
    writer.get_extra_info.side_effect = lambda key, default=None: (
        ("198.51.100.42", 54321)
        if key == "peername"
        else {"subject": ((("commonName", "Tenant_001"),),)}
        if key == "peercert"
        else default
    )
    writer.write = MagicMock()
    writer.drain = AsyncMock()
    writer.close = MagicMock()
    writer.wait_closed = AsyncMock()

    limiter = MagicMock(spec=RedisTokenBucketLimiter)
    limiter.acquire = AsyncMock(side_effect=RedisError("OOM command not allowed"))
    stream_buffer = MagicMock(spec=RedisStreamBuffer)
    dlq = DeadLetterQueue(str(tmp_path / "dlq.jsonl"))
    fw = ActiveDefenseFirewall(max_strikes=3)

    await handle_client(reader, writer, stream_buffer, limiter, dlq, fw)

    writer.write.assert_called_once_with(b"ERR: Gateway overloaded (Backpressure)\n")
    writer.drain.assert_awaited_once()
    writer.close.assert_called_once()
    writer.wait_closed.assert_awaited_once()
