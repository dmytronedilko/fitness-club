"""Feature flags from the configuration service flagd (OpenFeature, protocol OFREP over HTTP) - lab 6, D6.3.

    await flags.enabled("paired-enrollment", user_id)

The service is asked at `FLAGS_URL/ofrep/v1/evaluate/flags/<key>`; an answer is kept for FLAGS_CACHE_S seconds, so a
change of the flag reaches every instance within that time and without a restart. If the service does not answer, the
last known value is used for up to FLAGS_STALE_S seconds, then the default of the environment variable
`FLAG_<KEY>` (`paired-enrollment` -> `FLAG_PAIRED_ENROLLMENT`, `on` / `off`, `off` when it is not set).
"""

import os
import time

import httpx

from . import config
from .jsonlog import log

_cache: dict[tuple[str, str], tuple[bool, float]] = {}
_client: httpx.AsyncClient | None = None
_down = False


def _default(key: str) -> bool:
    return os.environ.get("FLAG_" + key.upper().replace("-", "_"), "off") == "on"


def clear() -> None:
    """For tests: forget the cache and the state of the service."""
    global _down
    _cache.clear()
    _down = False


async def enabled(key: str, subject: str = "anonymous") -> bool:
    global _client, _down
    now = time.monotonic()
    hit = _cache.get((key, subject))
    if hit is not None and now - hit[1] < config.FLAGS_CACHE_S:
        return hit[0]
    if _client is None:
        _client = httpx.AsyncClient(timeout=config.FLAGS_TIMEOUT_S)
    try:
        reply = await _client.post(
            f"{config.FLAGS_URL}/ofrep/v1/evaluate/flags/{key}", json={"context": {"targetingKey": subject}}
        )
        reply.raise_for_status()
        value = bool(reply.json()["value"])
    except (httpx.HTTPError, KeyError, ValueError) as error:
        if not _down:
            log("flags.unavailable", flag=key, error=type(error).__name__)
            _down = True
        if hit is not None and now - hit[1] < config.FLAGS_STALE_S:
            return hit[0]
        return _default(key)
    if _down:
        log("flags.recovered", flag=key)
        _down = False
    _cache[(key, subject)] = (value, now)
    return value
