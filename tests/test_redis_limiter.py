import asyncio
from typing import AsyncGenerator
import pytest_asyncio
from redis.asyncio import Redis
from src.limiter import RedisTokenBucketLimiter


@pytest_asyncio.fixture
async def redis_client() -> AsyncGenerator[Redis, None]:
    client = Redis.from_url("redis://127.0.0.1:6379", decode_responses=True)
    await client.delete(
        "cerberus:ratelimit:Tenant_Test_A",
        "cerberus:ratelimit:Tenant_Test_B",
    )
    yield client
    await client.delete(
        "cerberus:ratelimit:Tenant_Test_A",
        "cerberus:ratelimit:Tenant_Test_B",
    )
    await client.aclose()


async def test_redis_limiter_atomic_burst_and_refill(redis_client: Redis) -> None:
    limiter = RedisTokenBucketLimiter(redis_client=redis_client, capacity=3.0, refill_rate=2.0)

    # 5 requêtes concurrentes pour capacity=3 -> strictement 3 autorisées, 2 rejetées
    results = await asyncio.gather(
        *(limiter.acquire("Tenant_Test_A") for _ in range(5))
    )
    assert results.count(True) == 3
    assert results.count(False) == 2

    # Attente de 0.6s -> à 2 tokens/sec, ~1.2 token rechargé -> 1 requête autorisée
    await asyncio.sleep(0.6)
    assert await limiter.acquire("Tenant_Test_A") is True


async def test_redis_limiter_tenant_isolation(redis_client: Redis) -> None:
    limiter = RedisTokenBucketLimiter(redis_client=redis_client, capacity=1.0, refill_rate=0.5)

    assert await limiter.acquire("Tenant_Test_A") is True
    assert await limiter.acquire("Tenant_Test_A") is False
    # Tenant_Test_B dispose de sa propre clé Redis indépendante
    assert await limiter.acquire("Tenant_Test_B") is True
