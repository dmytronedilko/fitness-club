"""uvicorn server with a graceful end of work (compute, api and gateway; lab 1 D1.4 and lab 6 O6.3).

By default uvicorn closes its socket on SIGTERM, so a client would see a refused connection. Here
the first SIGTERM only starts draining: `/ready` answers 503 at once (the instance leaves the pool), the server keeps
listening for DRAIN_LINGER_S so that the balancer notices, `on_drain` stops accepting new work (compute: new passes
get 503; gateway: its connections are closed with 1012 slice by slice), and when everything that was accepted
is finished (`idle`) the server stops: the socket is closed and uvicorn waits for the requests that are still running
(at most SHUTDOWN_TIMEOUT_S).
"""

import asyncio
import signal
import time
from collections.abc import Awaitable, Callable
from types import FrameType

import uvicorn

from . import config, lifecycle
from .jsonlog import log


class DrainingServer(uvicorn.Server):
    def __init__(
        self,
        server_config: uvicorn.Config,
        idle: Callable[[], bool],
        name: str = "compute",
        on_drain: Callable[[], Awaitable[None]] | None = None,
    ) -> None:
        super().__init__(server_config)
        self._idle = idle
        self._name = name
        self._on_drain = on_drain
        self._drain_started = False
        self._draining_since: float | None = None

    def handle_exit(self, sig: int, frame: FrameType | None) -> None:
        if sig == signal.SIGTERM and self._draining_since is None:
            # only flags here: a signal handler must not take locks or write the log
            self._draining_since = time.monotonic()
            lifecycle.start_draining()
            return
        super().handle_exit(sig, frame)

    async def on_tick(self, counter: int) -> bool:
        since = self._draining_since
        if since is not None and not self.should_exit:
            if not self._drain_started:
                self._drain_started = True
                log(f"{self._name}.draining_started")
                if self._on_drain is not None:
                    asyncio.get_running_loop().create_task(self._on_drain())
            if counter % 10 == 0:
                log(f"{self._name}.draining", waited_s=round(time.monotonic() - since, 1))
            if self._idle() and time.monotonic() - since >= config.DRAIN_LINGER_S:
                log(f"{self._name}.drained", took_s=round(time.monotonic() - since, 2))
                self.should_exit = True
        return await super().on_tick(counter)
