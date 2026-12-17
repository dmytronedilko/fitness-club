"""Redis shared by all instances: rate limits, revoked tokens, login attempts, presence."""

from redis.asyncio import Redis

from . import config

_client: Redis | None = None


def client() -> Redis:
    global _client
    if _client is None:
        _client = Redis.from_url(config.REDIS_URL, decode_responses=True)
    return _client


async def close() -> None:
    if _client is not None:
        await _client.aclose()
