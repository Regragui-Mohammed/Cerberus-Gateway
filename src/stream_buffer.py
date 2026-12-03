import json
from typing import Any, Dict
from redis.asyncio import Redis
from redis.exceptions import RedisError
from src.models import TelemetryPayload


class StreamBackpressureError(Exception):
    """Raised when the Redis ingestion stream is saturated (noeviction OOM) or unreachable."""


class RedisStreamBuffer:
    """Asynchronous bounded ingestion buffer backed by Redis 7 Streams (XADD)."""

    def __init__(
        self,
        redis_client: Redis,
        stream_key: str = "cerberus:telemetry:stream",
        max_len: int = 100_000,
    ) -> None:
        self.redis: Redis = redis_client
        self.stream_key: str = stream_key
        self.max_len: int = max_len

    async def publish_validated(
        self,
        tenant_id: str,
        client_ip: str,
        payload: TelemetryPayload,
    ) -> str:
        """
        Appends a Pydantic-validated telemetry event to the Redis Stream.
        Uses approximate trimming (~ MAXLEN) for O(1) Radix-tree node eviction.
        """
        raw_metadata = getattr(payload, "metadata", None)
        serialized_metadata = json.dumps(raw_metadata if isinstance(raw_metadata, dict) else {})

        fields: Dict[Any, Any] = {
            "tenant_id": tenant_id,
            "client_ip": client_ip,
            "device_id": payload.device_id,
            "timestamp": payload.timestamp.isoformat(),
            "temperature": str(payload.temperature),
            "pressure": str(payload.pressure),
            "status": payload.status,
            "metadata": serialized_metadata,
        }

        try:
            raw_msg_id = await self.redis.xadd(
                name=self.stream_key,
                fields=fields,
                maxlen=self.max_len,
                approximate=True,
            )
            return raw_msg_id.decode("utf-8") if isinstance(raw_msg_id, bytes) else str(raw_msg_id)
        except RedisError as exc:
            raise StreamBackpressureError(f"Redis XADD failed: {exc}") from exc
