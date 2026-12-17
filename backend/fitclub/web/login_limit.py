"""Limit of failed login attempts, shared by all instances through Redis (Web lab 3, Д3.3).

Two sliding windows: one per login and one per address. The first does not depend on the address,
so changing the address does not give more guesses at one password. An attempt takes its slot BEFORE
the password is checked, in one Lua script, so a burst of parallel guesses cannot all see a free
slot. A successful login gives the slots back.
"""

import hashlib
import uuid

from fastapi import Request
from redis.exceptions import RedisError

from ..platform import cache, config
from ..platform.jsonlog import log
from ..platform.problems import Problem

_TAKE = """
local t = redis.call('TIME')
local now = t[1] * 1000000 + t[2]
local window = tonumber(ARGV[1]) * 1000000
local wait = 0
for i, key in ipairs(KEYS) do
  redis.call('ZREMRANGEBYSCORE', key, '-inf', now - window)
  if redis.call('ZCARD', key) >= tonumber(ARGV[2 + i]) then
    local oldest = redis.call('ZRANGE', key, 0, 0, 'WITHSCORES')
    wait = math.max(wait, 1, math.ceil((tonumber(oldest[2]) + window - now) / 1000000))
  end
end
if wait > 0 then return wait end
for i, key in ipairs(KEYS) do
  redis.call('ZADD', key, now, ARGV[2])
  redis.call('EXPIRE', key, ARGV[1])
end
return 0
"""


def client_address(request: Request) -> str:
    # nginx appends the address it saw, so only the last element can be trusted
    forwarded = request.headers.get("x-forwarded-for")
    if forwarded:
        return forwarded.rsplit(",", 1)[-1].strip()
    return request.client.host if request.client else "unknown"


def keys(login: str, address: str) -> tuple[str, str]:
    # the login is hashed: its length and characters do not get into key names
    digest = hashlib.sha256(login.encode()).hexdigest()
    return f"login-failures:login:{digest}", f"login-failures:address:{address}"


class Attempt:
    def __init__(self, login: str, address: str, member: str | None) -> None:
        self._login, self._address, self._member = login, address, member

    async def succeeded(self) -> None:
        if self._member is None:
            return
        try:
            async with cache.client().pipeline(transaction=True) as pipe:
                pipe.delete(self._login)
                pipe.zrem(self._address, self._member)
                await pipe.execute()
        except (RedisError, OSError) as error:
            log("login_limit.unavailable", error=type(error).__name__)


async def take(login: str, address: str) -> Attempt:
    """Reserve one attempt, or refuse with 429 and Retry-After."""
    by_login, by_address = keys(login, address)
    if config.LOGIN_MAX_FAILURES <= 0:
        return Attempt(by_login, by_address, None)
    member = uuid.uuid4().hex
    try:
        wait = await cache.client().eval(
            _TAKE,
            2,
            by_login,
            by_address,
            config.LOGIN_WINDOW_S,
            member,
            config.LOGIN_MAX_FAILURES,
            config.LOGIN_MAX_FAILURES_PER_IP,
        )
    except (RedisError, OSError) as error:
        # unlike the rate limit of changes, this one protects passwords: without it nobody logs in
        log("login_limit.unavailable", error=type(error).__name__)
        raise Problem(
            503, "login-unavailable", "Login is temporarily unavailable", headers={"Retry-After": "5"}
        ) from None
    if wait:
        raise Problem(
            429,
            "too-many-login-attempts",
            "Too many failed login attempts",
            "Wait before trying again",
            headers={"Retry-After": str(int(wait))},
        )
    return Attempt(by_login, by_address, member)
