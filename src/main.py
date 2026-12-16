import asyncio
import logging
import os
import signal
import socket
import ssl

from pydantic import ValidationError
from redis.asyncio import Redis
from redis.exceptions import RedisError

from src.dlq import DeadLetterQueue
from src.firewall import ActiveDefenseFirewall
from src.limiter import RedisTokenBucketLimiter
from src.models import TelemetryPayload
from src.stream_buffer import RedisStreamBuffer, StreamBackpressureError

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)
logger = logging.getLogger("cerberus.gateway")

DEFAULT_REDIS_URL = os.getenv("REDIS_URL", "redis://127.0.0.1:6379")
DEFAULT_STREAM_KEY = os.getenv("STREAM_KEY", "cerberus:telemetry:stream")
DEFAULT_STREAM_MAXLEN = int(os.getenv("STREAM_MAXLEN", "100000"))
DEFAULT_DLQ_PATH = os.getenv("DLQ_PATH", "logs/dlq.jsonl")


def build_mtls_context() -> ssl.SSLContext:
    """Configures Mutual TLS (mTLS) enforcing client certificate verification."""
    context = ssl.create_default_context(ssl.Purpose.CLIENT_AUTH)
    context.load_cert_chain(
        certfile="config/certs/server.pem",
        keyfile="config/certs/server.key",
    )
    context.load_verify_locations(cafile="config/certs/ca.pem")
    context.verify_mode = ssl.CERT_REQUIRED
    return context


def extract_tenant_id(writer: asyncio.StreamWriter) -> str:
    """Extracts the Common Name (CN) from the verified client X.509 certificate."""
    cert = writer.get_extra_info("peercert")
    if not cert or "subject" not in cert:
        return "unknown_tenant"
    subject = dict(x[0] for x in cert["subject"])
    return str(subject.get("commonName", "unknown_tenant"))


async def handle_client(
    reader: asyncio.StreamReader,
    writer: asyncio.StreamWriter,
    stream_buffer: RedisStreamBuffer,
    limiter: RedisTokenBucketLimiter,
    dlq: DeadLetterQueue,
    firewall: ActiveDefenseFirewall,
) -> None:
    """
    Handles an incoming mTLS client connection:
    1. Enforces distributed atomic rate limiting (Redis Lua).
    2. Validates JSON strictly via Pydantic V2 at the edge before buffering.
    3. Pushes validated events into the bounded Redis Stream (XADD).
    """
    peername = writer.get_extra_info("peername")
    client_ip: str = str(peername[0]) if peername else "0.0.0.0"
    tenant_id = extract_tenant_id(writer)

    try:
        # 1. Distributed per-tenant Token-Bucket rate limit (fail-closed on Redis OOM/outage)
        try:
            allowed = await limiter.acquire(tenant_id)
        except RedisError as exc:
            logger.error("Redis rate-limiter unavailable/saturated (fail-closed): %s", exc)
            writer.write(b"ERR: Gateway overloaded (Backpressure)\n")
            await writer.drain()
            return

        if not allowed:
            logger.warning("Rate limit exceeded | Tenant: %s | IP: %s", tenant_id, client_ip)
            await firewall.record_violation(
                client_ip,
                reason=f"Rate limit exceeded by {tenant_id}",
            )
            writer.write(b"ERR: Rate limit exceeded\n")
            await writer.drain()
            return

        # 2. Bounded network read (Slowloris protection)
        data = await asyncio.wait_for(reader.read(4096), timeout=5.0)
        if not data:
            return

        try:
            raw_payload = data.decode("utf-8").strip()
        except UnicodeDecodeError:
            await firewall.record_violation(client_ip, reason="Non-UTF8 binary fuzzing")
            writer.write(b"ERR: Invalid encoding\n")
            await writer.drain()
            return

        # 3. Strict Pydantic V2 validation BEFORE buffering to Redis Streams
        try:
            payload = TelemetryPayload.model_validate_json(raw_payload)
        except ValidationError as err:
            logger.warning(
                "Invalid payload from %s (%s) -> Routing to DLQ",
                tenant_id,
                client_ip,
            )
            await dlq.record_failure(
                tenant_id=tenant_id,
                raw_payload=raw_payload,
                error_type=type(err).__name__,
                error_details=str(err),
            )
            await firewall.record_violation(
                client_ip,
                reason=f"Malformed telemetry JSON from {tenant_id}",
            )
            writer.write(b"ERR: Schema validation failed\n")
            await writer.drain()
            return

        # 4. Push validated telemetry reading into Redis Stream
        try:
            msg_id = await stream_buffer.publish_validated(tenant_id, client_ip, payload)
            writer.write(f"ACK: Buffered ({msg_id})\n".encode("utf-8"))
        except StreamBackpressureError:
            logger.error("Redis ingestion buffer saturated! Dropping packet from %s", tenant_id)
            writer.write(b"ERR: Gateway overloaded (Backpressure)\n")

        await writer.drain()

    except asyncio.TimeoutError:
        await firewall.record_violation(client_ip, reason="Connection read timeout (Slowloris)")
    finally:
        writer.close()
        await writer.wait_closed()


async def main() -> None:
    redis_client = Redis.from_url(DEFAULT_REDIS_URL, decode_responses=True)
    limiter = RedisTokenBucketLimiter(redis_client=redis_client, capacity=10.0, refill_rate=5.0)
    stream_buffer = RedisStreamBuffer(
        redis_client=redis_client,
        stream_key=DEFAULT_STREAM_KEY,
        max_len=DEFAULT_STREAM_MAXLEN,
    )
    dlq = DeadLetterQueue(DEFAULT_DLQ_PATH)
    firewall = ActiveDefenseFirewall(
        max_strikes=3,
        strike_window=60.0,
        ban_duration="60s",
        protected_ips=set(),
    )

    ssl_ctx = build_mtls_context()

    async def client_connected_cb(
        reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        await handle_client(reader, writer, stream_buffer, limiter, dlq, firewall)

    if os.environ.get("LISTEN_FDS"):
        sock = socket.fromfd(3, socket.AF_INET, socket.SOCK_STREAM)
        server = await asyncio.start_server(client_connected_cb, sock=sock, ssl=ssl_ctx)
        logger.info("Cerberus Gateway started via Systemd Socket Activation (FD 3)")
    else:
        server = await asyncio.start_server(
            client_connected_cb, host="0.0.0.0", port=8443, ssl=ssl_ctx
        )
        logger.info("Cerberus Gateway listening on 0.0.0.0:8443 (Standalone mTLS)")

    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop_event.set)

    async with server:
        await stop_event.wait()

    logger.info("Shutting down Cerberus Gateway gracefully...")
    await redis_client.aclose()
    logger.info("Shutdown complete.")


if __name__ == "__main__":
    asyncio.run(main())
