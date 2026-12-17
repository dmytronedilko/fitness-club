"""The connection of the compute process to the Ray cluster and the two ways of running a pass on it.

`ray` is imported inside the methods: a process with EXECUTION=local never loads it, and the unit tests
run without it.

Both executors give the engine the same four things: `connect`, `submit`, `wait` and `result`.
Tasks: every pass is a task, Ray picks a worker process for it. Actors: a fixed set of long-lived
processes, a pass is a call of one of them; the actor with the fewest calls in flight gets it.
"""

import logging
import threading
from dataclasses import dataclass
from typing import Any, Protocol

from ..domain.turnstile import Job
from ..platform import config


@dataclass(frozen=True)
class Handle:
    """A pass submitted to the cluster."""

    ref: Any
    job: Job
    actor: int | None = None

    def __hash__(self) -> int:
        return id(self)

    def __eq__(self, other: object) -> bool:
        return self is other


class Executor(Protocol):
    mode: str

    def connect(self) -> None: ...
    def reset(self) -> None: ...
    def submit(self, job: Job, slow_ms: float) -> Handle: ...
    def wait(self, handles: list[Handle], timeout: float) -> list[Handle]: ...
    def result(self, handle: Handle) -> dict[str, Any]: ...


class Cluster:
    """One client connection per process. `connect` may be called by many threads and can be repeated."""

    def __init__(self, address: str) -> None:
        self.address = address
        self._lock = threading.Lock()
        self.connected = False

    def connect(self) -> None:
        import ray

        with self._lock:
            if self.connected and ray.is_initialized():
                return
            if ray.is_initialized():
                ray.shutdown()
            ray.init(address=self.address, namespace="fitclub", logging_level=logging.WARNING)
            self.connected = True

    def reset(self) -> None:
        import ray

        with self._lock:
            self.connected = False
            try:
                ray.shutdown()
            except Exception:  # noqa: BLE001 - the connection may be gone already
                pass


_shared: Cluster | None = None


def shared_cluster() -> Cluster:
    """The one connection of this process: the passes and the parts of the integral use it together."""
    global _shared
    if _shared is None:
        _shared = Cluster(config.RAY_ADDRESS)
    return _shared


class _RayExecutor:
    mode = ""

    def __init__(self, cluster: Cluster) -> None:
        self.cluster = cluster

    def connect(self) -> None:
        self.cluster.connect()

    def reset(self) -> None:
        self.cluster.reset()

    def wait(self, handles: list[Handle], timeout: float) -> list[Handle]:
        import ray

        by_ref = {handle.ref: handle for handle in handles}
        ready, _ = ray.wait(list(by_ref), num_returns=len(by_ref), timeout=timeout)
        return [by_ref[ref] for ref in ready]

    def result(self, handle: Handle) -> dict[str, Any]:
        import ray

        return ray.get(handle.ref)


class TaskExecutor(_RayExecutor):
    mode = "tasks"

    def submit(self, job: Job, slow_ms: float) -> Handle:
        from .ray_tasks import entry_task

        # the same arguments in every attempt: Ray repeats the call with them after the loss of an executor
        options = entry_task.options(max_retries=config.RAY_MAX_RETRIES, retry_exceptions=True)
        ref = options.remote(job.entry_id, slow_ms)
        return Handle(ref, job)


class ActorExecutor(_RayExecutor):
    mode = "actors"

    def __init__(self, cluster: Cluster, count: int) -> None:
        super().__init__(cluster)
        self.count = count
        self._actors: list[Any] = []
        self._calls: list[int] = []
        self._lock = threading.Lock()

    def connect(self) -> None:
        super().connect()
        from .ray_tasks import EntryActor

        with self._lock:
            if self._actors:
                return
            # restarted and retried after the loss of the process, like the tasks
            options = {"max_restarts": -1, "max_task_retries": config.RAY_MAX_RETRIES}
            self._actors = [EntryActor.options(**options).remote() for _ in range(self.count)]
            self._calls = [0] * self.count

    def reset(self) -> None:
        with self._lock:
            self._actors, self._calls = [], []
        super().reset()

    def submit(self, job: Job, slow_ms: float) -> Handle:
        with self._lock:
            index = min(range(len(self._actors)), key=self._calls.__getitem__)
            self._calls[index] += 1
            actor = self._actors[index]
        return Handle(actor.handle.remote(job.entry_id, slow_ms), job, actor=index)

    def wait(self, handles: list[Handle], timeout: float) -> list[Handle]:
        ready = super().wait(handles, timeout)
        with self._lock:
            for handle in ready:
                if handle.actor is not None and handle.actor < len(self._calls):
                    self._calls[handle.actor] -= 1
        return ready


def create(mode: str, in_flight_limit: int) -> Executor:
    cluster = shared_cluster()
    if mode == "tasks":
        return TaskExecutor(cluster)
    if mode == "actors":
        return ActorExecutor(cluster, config.RAY_ACTORS or in_flight_limit)
    raise ValueError(f"RAY_MODE must be 'tasks' or 'actors', got {mode!r}")
