from redis.asyncio import Redis
from redis.commands.core import AsyncScript

TOKEN_BUCKET_LUA = """
local key = KEYS[1]
local capacity = tonumber(ARGV[1])
local refill_rate = tonumber(ARGV[2])
local requested = tonumber(ARGV[3])

local now_raw = redis.call("TIME")
local now = tonumber(now_raw[1]) + (tonumber(now_raw[2]) / 1000000.0)

local bucket = redis.call("HMGET", key, "tokens", "last_refill")
local tokens = tonumber(bucket[1])
local last_refill = tonumber(bucket[2])
local is_new = false

if not tokens or not last_refill then
    tokens = capacity
    last_refill = now
    is_new = true
else
    local elapsed = math.max(0, now - last_refill)
    tokens = math.min(capacity, tokens + (elapsed * refill_rate))
end

local allowed = 0
if tokens >= requested then
    tokens = tokens - requested
    allowed = 1
end

if allowed == 1 or is_new then
    redis.call("HSET", key, "tokens", tokens, "last_refill", now)
    local ttl_ms = math.ceil((capacity / refill_rate) * 2000)
    redis.call("PEXPIRE", key, ttl_ms)
end

return allowed
"""


class RedisTokenBucketLimiter:
    """Distributed atomic Token-Bucket rate limiter backed by Redis Lua execution."""

    def __init__(
        self,
        redis_client: Redis,
        capacity: float = 10.0,
        refill_rate: float = 5.0,
    ) -> None:
        self.redis: Redis = redis_client
        self.capacity: float = float(capacity)
        self.refill_rate: float = float(refill_rate)
        self._script: AsyncScript = self.redis.register_script(TOKEN_BUCKET_LUA)

    async def acquire(self, tenant_id: str, tokens: float = 1.0) -> bool:
        """
        Atomically checks and consumes tokens for a given tenant in Redis.
        Returns True if allowed, False if the tenant exceeded their quota.
        """
        key = f"cerberus:ratelimit:{tenant_id}"
        allowed = await self._script(
            keys=[key],
            args=[self.capacity, self.refill_rate, tokens],
        )
        return int(allowed) == 1
