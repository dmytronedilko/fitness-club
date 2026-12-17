"""Seat allocator process (ROLE=coordinator): coordinator-a and coordinator-b.

Foundation: waits until etcd answers, then idles until SIGTERM. It takes no role and writes nothing.
"""

import signal
import threading

from ..platform import config
from ..platform.jsonlog import log
from .etcd import Etcd


def run() -> None:
    stop = threading.Event()
    for sig in (signal.SIGTERM, signal.SIGINT):
        signal.signal(sig, lambda *_: stop.set())

    client = Etcd(config.ETCD_URL)
    while not stop.is_set():
        try:
            client.get("/health-probe")
            log("coordinator.started", lease_ttl_s=config.LEASE_TTL_S)
            break
        except OSError:
            stop.wait(1)

    stop.wait()
    log("coordinator.stopped")
