"""uvicorn server of the role compute, with a graceful end of work.

By default uvicorn closes its socket on SIGTERM, so a client would see a refused connection. Here
the first SIGTERM only starts draining: the server keeps listening and answers new passes with 503,
the workers finish everything that was accepted, and only then does the server stop.
"""

import signal
import time
from collections.abc import Callable
from types import FrameType

import uvicorn

from ..platform import config, lifecycle
from ..platform.jsonlog import log


class DrainingServer(uvicorn.Server):
    def __init__(self, server_config: uvicorn.Config, idle: Callable[[], bool]) -> None:
        super().__init__(server_config)
        self._idle = idle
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
            if counter % 10 == 0:
                log("compute.draining", waited_s=round(time.monotonic() - since, 1))
            if self._idle() and time.monotonic() - since >= config.DRAIN_LINGER_S:
                log("compute.drained", took_s=round(time.monotonic() - since, 2))
                self.should_exit = True
        return await super().on_tick(counter)
