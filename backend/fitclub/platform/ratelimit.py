"""Rate limit of changing requests, shared by all instances through Redis (Web lab 2, Д2.1).

A sliding window of 60 seconds per user, kept as a sorted set of request times. One Lua script
counts and records, so two instances cannot both see the last free slot, and the clock is the
clock of Redis, so the instances do not have to agree on time.
"""

import uuid

from redis.exceptions import RedisError

from . import cache, config
from .jsonlog import log
from .problems import Problem

WINDOW_S = 60

_SCRIPT = """
local t = redis.call('TIME')
local now = t[1] * 1000000 + t[2]
local window = tonumber(ARGV[1]) * 1000000
redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', now - window)
if redis.call('ZCARD', KEYS[1]) < tonumber(ARGV[2]) then
  redis.call('ZADD', KEYS[1], now, ARGV[3])
  redis.call('EXPIRE', KEYS[1], ARGV[1])
  return 0
end
local oldest = redis.call('ZRANGE', KEYS[1], 0, 0, 'WITHSCORES')
return math.max(1, math.ceil((tonumber(oldest[2]) + window - now) / 1000000))
"""


async def check(user_id: str) -> None:
    """Count one changing request of the user, or refuse it with 429 and Retry-After."""
    limit = config.RATE_LIMIT_PER_MIN
    if limit <= 0:
        return
    try:
        wait = await cache.client().eval(_SCRIPT, 1, f"ratelimit:{user_id}", WINDOW_S, limit, uuid.uuid4().hex)
    except (RedisError, OSError) as error:
        # the limit protects capacity, not correctness: without Redis requests are let through
        log("ratelimit.unavailable", error=type(error).__name__)
        return
    if wait:
        raise Problem(
            429,
            "too-many-requests",
            "Too many changing requests",
            f"The limit is {limit} changing requests per minute",
            headers={"Retry-After": str(int(wait))},
        )
