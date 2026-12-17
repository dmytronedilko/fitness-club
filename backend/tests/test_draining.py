"""SIGTERM handling of the compute server (Д1.4), without real signals or sockets."""

import asyncio
import signal

import pytest
import uvicorn

from fitclub.compute import server as srv
from fitclub.compute.entries import Turnstile
from fitclub.platform import config, lifecycle
from fitclub.platform.problems import Problem


@pytest.fixture(autouse=True)
def not_draining(monkeypatch):
    monkeypatch.setattr(lifecycle, "_draining", False)
    monkeypatch.setattr(config, "DRAIN_LINGER_S", 0.0)


def make(idle):
    return srv.DrainingServer(uvicorn.Config(app=lambda *_: None), idle=idle)


def test_the_first_sigterm_drains_instead_of_stopping():
    server = make(lambda: False)
    server.handle_exit(signal.SIGTERM, None)
    assert lifecycle.is_draining()
    assert not server.should_exit


def test_the_server_keeps_running_while_work_is_left_and_stops_when_it_is_done():
    idle = False
    server = make(lambda: idle)
    server.handle_exit(signal.SIGTERM, None)
    assert not asyncio.run(server.on_tick(1))
    idle = True
    assert asyncio.run(server.on_tick(2))
    assert server.should_exit


def test_it_keeps_answering_for_the_linger_time(monkeypatch):
    monkeypatch.setattr(config, "DRAIN_LINGER_S", 3600.0)
    server = make(lambda: True)
    server.handle_exit(signal.SIGTERM, None)
    assert not asyncio.run(server.on_tick(1))


def test_a_second_sigterm_is_an_ordinary_stop():
    server = make(lambda: False)
    server.handle_exit(signal.SIGTERM, None)
    server.handle_exit(signal.SIGTERM, None)
    assert server.should_exit


def test_ctrl_c_is_not_changed():
    server = make(lambda: False)
    server.handle_exit(signal.SIGINT, None)
    assert server.should_exit
    assert not lifecycle.is_draining()


def test_new_requests_get_503_while_draining():
    lifecycle.start_draining()
    turnstile = Turnstile()
    with pytest.raises(Problem) as refused:
        asyncio.run(turnstile.accept(None, 0.0))  # refused before the body or the database is touched
    assert refused.value.status == 503
    assert turnstile.engine.counts() == (0, 0)
