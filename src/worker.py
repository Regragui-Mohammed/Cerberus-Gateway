import asyncio
from datetime import datetime
import ipaddress
import json
import logging
import math
import os
import signal
import socket
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple

from redis.asyncio import Redis
from redis.exceptions import RedisError, ResponseError

from src.database import Database, db
from src.dlq import DeadLetterQueue
from src.repository import TelemetryBatchRecord, TelemetryRepository

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("cerberus.worker")

DEFAULT_REDIS_URL = os.getenv("REDIS_URL", "redis://127.0.0.1:6379")
DEFAULT_STREAM_KEY = os.getenv("STREAM_KEY", "cerberus:telemetry:stream")
DEFAULT_GROUP_NAME = os.getenv("GROUP_NAME", "cerberus_pg_workers")
DEFAULT_CONSUMER_NAME = os.getenv("CONSUMER_NAME", f"worker-{socket.gethostname()}-{os.getpid()}")
DEFAULT_BATCH_SIZE = int(os.getenv("BATCH_SIZE", "500"))
DEFAULT_BLOCK_MS = int(os.getenv("BLOCK_MS", "1000"))
DEFAULT_CLAIM_IDLE_MS = int(os.getenv("CLAIM_IDLE_MS", "30000"))
DEFAULT_WORKER_DLQ_PATH = os.getenv("WORKER_DLQ_PATH", "logs/worker_dlq.jsonl")
VALID_STATUSES = frozenset({"OK", "WARNING", "CRITICAL"})


def parse_stream_entries(
    entries: Sequence[Tuple[str, Mapping[str, str]]],
) -> Tuple[List[str], List[TelemetryBatchRecord], List[Tuple[str, Dict[str, str], str]]]:
    """
    Converts raw Redis Stream field maps into immutable TelemetryBatchRecord DTOs.
    Validates DB schema constraints (IP, status enum, numeric bounds) per entry and
    isolates malformed entries ("poison pills") instead of aborting the whole batch.
    """
    valid_msg_ids: List[str] = []
    records: List[TelemetryBatchRecord] = []
    poison_entries: List[Tuple[str, Dict[str, str], str]] = []

    for msg_id, fields in entries:
        try:
            raw_meta = fields.get("metadata", "{}")
            parsed_meta = json.loads(raw_meta)
            metadata: Dict[str, Any] = parsed_meta if isinstance(parsed_meta, dict) else {}

            tenant_id = fields["tenant_id"].strip()
            device_id = fields["device_id"].strip()
            if not tenant_id or len(tenant_id) > 64:
                raise ValueError(f"Invalid tenant_id length: {tenant_id!r}")
            if not device_id or len(device_id) > 64:
                raise ValueError(f"Invalid device_id length: {device_id!r}")

            temperature = float(fields["temperature"])
            pressure = float(fields["pressure"])
            if not math.isfinite(temperature) or not (-50.0 <= temperature <= 150.0):
                raise ValueError(f"Temperature out of bounds [-50, 150]: {temperature}")
            if not math.isfinite(pressure) or not (300.0 <= pressure <= 1100.0):
                raise ValueError(f"Pressure out of bounds [300, 1100]: {pressure}")

            status = fields["status"]
            if status not in VALID_STATUSES:
                raise ValueError(f"Invalid status value: {status!r}")

            normalized_ip = str(ipaddress.ip_address(fields["client_ip"]))

            record = TelemetryBatchRecord(
                timestamp=datetime.fromisoformat(fields["timestamp"]),
                tenant_id=tenant_id,
                device_id=device_id,
                temperature=temperature,
                pressure=pressure,
                status=status,
                client_ip=normalized_ip,
                stream_msg_id=msg_id,
                metadata=metadata,
            )
            valid_msg_ids.append(msg_id)
            records.append(record)
        except (KeyError, ValueError, TypeError) as exc:
            poison_entries.append((msg_id, dict(fields), f"{type(exc).__name__}: {exc}"))

    return valid_msg_ids, records, poison_entries


class TelemetryWorker:
    """Asynchronous Redis Streams consumer flushing batches into TimescaleDB."""

    def __init__(
        self,
        redis_client: Redis,
        repository: TelemetryRepository,
        stream_key: str = DEFAULT_STREAM_KEY,
        group_name: str = DEFAULT_GROUP_NAME,
        consumer_name: str = DEFAULT_CONSUMER_NAME,
        batch_size: int = DEFAULT_BATCH_SIZE,
        block_ms: int = DEFAULT_BLOCK_MS,
        claim_idle_ms: int = DEFAULT_CLAIM_IDLE_MS,
        dlq: Optional[DeadLetterQueue] = None,
    ) -> None:
        self.redis: Redis = redis_client
        self.repo: TelemetryRepository = repository
        self.stream_key: str = stream_key
        self.group_name: str = group_name
        self.consumer_name: str = consumer_name
        self.batch_size: int = batch_size
        self.block_ms: int = block_ms
        self.claim_idle_ms: int = claim_idle_ms
        self.dlq: DeadLetterQueue = dlq or DeadLetterQueue(DEFAULT_WORKER_DLQ_PATH)

    async def ensure_consumer_group(self) -> None:
        """Creates the Redis Consumer Group and underlying stream if they do not exist."""
        try:
            await self.redis.xgroup_create(
                name=self.stream_key,
                groupname=self.group_name,
                id="0",
                mkstream=True,
            )
            logger.info(
                "Created consumer group '%s' on stream '%s'",
                self.group_name,
                self.stream_key,
            )
        except ResponseError as exc:
            if "BUSYGROUP" not in str(exc):
                raise

    async def process_once(self) -> int:
        """
        Executes one recovery + ingestion batch cycle:
        1. Reclaims stalled PEL entries via XAUTOCLAIM.
        2. Reads new entries via XREADGROUP (without blocking if reclaimed entries exist).
        3. Isolates malformed entries into worker DLQ and persists valid records via binary COPY.
        4. Acknowledges all handled entries via XACK.
        """
        reclaim_res: Any = await self.redis.xautoclaim(
            name=self.stream_key,
            groupname=self.group_name,
            consumername=self.consumer_name,
            min_idle_time=self.claim_idle_ms,
            start_id="0-0",
            count=self.batch_size,
        )
        reclaimed: List[Tuple[str, Dict[str, str]]] = (
            list(reclaim_res[1]) if reclaim_res and len(reclaim_res) > 1 else []
        )

        new_entries: List[Tuple[str, Dict[str, str]]] = []
        remaining = self.batch_size - len(reclaimed)
        if remaining > 0:
            read_res: Any = await self.redis.xreadgroup(
                groupname=self.group_name,
                consumername=self.consumer_name,
                streams={self.stream_key: ">"},
                count=remaining,
                block=None if reclaimed else self.block_ms,
            )
            new_entries = list(read_res[0][1]) if read_res else []

        batch_entries = reclaimed + new_entries
        if not batch_entries:
            return 0

        valid_msg_ids, records, poison_entries = parse_stream_entries(batch_entries)

        for p_msg_id, p_fields, p_err in poison_entries:
            logger.error("Poison stream entry %s routed to worker DLQ: %s", p_msg_id, p_err)
            await self.dlq.record_failure(
                tenant_id=p_fields.get("tenant_id", "unknown_tenant"),
                raw_payload=json.dumps(p_fields),
                error_type="MalformedStreamEntry",
                error_details=p_err,
            )

        inserted = 0
        if records:
            inserted = await self.repo.copy_batch_idempotent(records)

        ack_ids = valid_msg_ids + [p[0] for p in poison_entries]
        if ack_ids:
            await self.redis.xack(self.stream_key, self.group_name, *ack_ids)

        logger.info(
            "Flushed %d/%d records to TimescaleDB (reclaimed=%d, new=%d, poison_dlq=%d)",
            inserted,
            len(valid_msg_ids),
            len(reclaimed),
            len(new_entries),
            len(poison_entries),
        )
        return len(valid_msg_ids)


async def run_worker(database: Optional[Database] = None) -> None:
    """Entrypoint managing database pool, Redis client, and graceful shutdown."""
    active_db = database or db
    redis_client = Redis.from_url(DEFAULT_REDIS_URL, decode_responses=True)

    await active_db.connect()
    repo = TelemetryRepository(active_db)
    worker = TelemetryWorker(redis_client=redis_client, repository=repo)
    await worker.ensure_consumer_group()

    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop_event.set)

    logger.info(
        "Cerberus worker '%s' listening on stream '%s' (group '%s')",
        worker.consumer_name,
        worker.stream_key,
        worker.group_name,
    )

    try:
        while not stop_event.is_set():
            try:
                await worker.process_once()
            except (RedisError, Exception) as exc:
                logger.error("Batch flush failed (entries remain in PEL): %s", exc)
                await asyncio.sleep(1.0)
    finally:
        await active_db.disconnect()
        await redis_client.aclose()
        logger.info("Cerberus worker shutdown complete.")


if __name__ == "__main__":
    asyncio.run(run_worker())
