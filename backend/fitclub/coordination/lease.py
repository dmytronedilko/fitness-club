"""The role "seat allocator" through an etcd lease (DPC lab 6, O6.1).

The owner key `/roles/assigner` is created in one transaction ("only if it does not exist") and bound to a lease with
a TTL of at most 5 s. A keepalive thread prolongs the lease. If the owner dies or is frozen, the lease expires, etcd
deletes the key and another coordinator creates it again. The GENERATION of the owner is the etcd revision at which
the key was created: a later owner always has a larger number (never the clock and never a random number).

`held` is only a hint for the owner itself. It cannot be the protection: a frozen process does not see time passing,
so the resource checks the generation (resource.py).
"""

import threading
import time

from ..platform.jsonlog import log
from .etcd import Etcd, b64


class Role:
    def __init__(self, etcd: Etcd, key: str, owner: str, ttl_s: int, renew_s: float) -> None:
        self.etcd, self.key, self.owner, self.ttl_s, self.renew_s = etcd, key, owner, ttl_s, renew_s
        self.lease: str | None = None
        self.generation = 0
        self._deadline = 0.0
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None

    @property
    def held(self) -> bool:
        return self.lease is not None and time.monotonic() < self._deadline

    def try_acquire(self) -> int | None:
        """The generation if this coordinator became the owner, otherwise None."""
        lease = self.etcd.grant(self.ttl_s)
        reply = self.etcd.txn(
            compare=[{"key": b64(self.key), "target": "CREATE", "result": "EQUAL", "create_revision": "0"}],
            success=[{"request_put": {"key": b64(self.key), "value": b64(self.owner), "lease": lease}}],
        )
        if not reply.get("succeeded"):
            self.etcd.revoke(lease)
            return None
        stored = self.etcd.get(self.key)
        if stored is None or stored["value"] != self.owner:
            return None  # lost it at once
        self.lease, self.generation = lease, stored["create_revision"]
        self._deadline = time.monotonic() + self.ttl_s
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._keepalive, args=(self._stop,), daemon=True)
        self._thread.start()
        return self.generation

    def _keepalive(self, stop: threading.Event) -> None:
        while not stop.wait(self.renew_s):
            try:
                left = self.etcd.keepalive(self.lease or "")
            except OSError as error:
                log("coordinator.keepalive_failed", error=type(error).__name__)
                continue
            if left <= 0:
                log("coordinator.lease_lost", generation=self.generation)
                self._deadline = 0.0
                return
            self._deadline = time.monotonic() + left

    def release(self) -> None:
        """Give the role up at once (a graceful stop): the lease is revoked, the key disappears."""
        self._stop.set()
        lease, self.lease = self.lease, None
        if lease:
            try:
                self.etcd.revoke(lease)
            except OSError:
                pass  # the lease then simply expires
