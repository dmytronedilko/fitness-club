"""Feature flags over OFREP (lab 6, D6.3): the answer is cached, a change comes through, flagd away -> the default."""

import asyncio

import httpx
import pytest

from fitclub.platform import config, flags


class Fake:
    def __init__(self):
        self.value = True
        self.down = False
        self.calls = 0

    async def post(self, url, json):
        self.calls += 1
        if self.down:
            raise httpx.ConnectError("away")
        assert url.endswith("/ofrep/v1/evaluate/flags/paired-enrollment")
        return httpx.Response(
            200, json={"value": self.value, "key": "paired-enrollment"}, request=httpx.Request("POST", url)
        )


@pytest.fixture
def fake(monkeypatch):
    flags.clear()
    fake = Fake()
    monkeypatch.setattr(flags, "_client", fake)
    monkeypatch.setattr(config, "FLAGS_CACHE_S", 0.05)
    monkeypatch.delenv("FLAG_PAIRED_ENROLLMENT", raising=False)
    yield fake
    flags.clear()


def ask():
    return asyncio.run(flags.enabled("paired-enrollment", "u1"))


def test_the_answer_is_cached_for_a_short_time(fake):
    assert ask() is True
    assert ask() is True
    assert fake.calls == 1


def test_a_change_of_the_flag_comes_through_without_restart(fake, monkeypatch):
    assert ask() is True
    fake.value = False
    monkeypatch.setattr(config, "FLAGS_CACHE_S", 0.0)
    assert ask() is False


def test_when_flagd_is_away_the_last_value_is_used_then_the_default(fake, monkeypatch):
    assert ask() is True
    fake.down = True
    monkeypatch.setattr(config, "FLAGS_CACHE_S", 0.0)
    assert ask() is True  # last known
    monkeypatch.setattr(config, "FLAGS_STALE_S", 0.0)
    assert ask() is False  # nothing known, the environment default is off
    monkeypatch.setenv("FLAG_PAIRED_ENROLLMENT", "on")
    assert ask() is True
