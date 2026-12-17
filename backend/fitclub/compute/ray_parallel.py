"""The parts of one computation as tasks of Ray, on the nodes of the cluster (DPC lab 3, Д3.2).

The same interface as `parallel.Run` (`active`, `cancel`, `collect`), so the rest of the computation of
lab 2 does not know where the parts run. Differences that follow from the cluster: the parts never
share memory (only the mode `local` is possible), and the nodes have no common monotonic clock, so the
times of the parts are wall-clock (all containers of the stand use the clock of one host).
"""

import time
from types import SimpleNamespace
from typing import Any

from ..platform import config
from .parallel import Report, WorkerStats
from .raycluster import shared_cluster


class RayRun:
    def __init__(self, spec: Any, chunks: list[Any]) -> None:
        import ray

        from .ray_tasks import integral_part

        shared_cluster().connect()
        self.control = SimpleNamespace(shared=SimpleNamespace(value=0.0))  # nothing is shared between nodes
        self.spawned_at = time.time()
        self._cancelled = False
        self.refs = [integral_part.remote(spec, chunk) for chunk in chunks]
        self._ray = ray

    def active(self) -> int:
        """Parts that have not finished; after a cancel this goes to zero."""
        if self._cancelled:
            return 0
        ready, _ = self._ray.wait(self.refs, num_returns=len(self.refs), timeout=0)
        return len(self.refs) - len(ready)

    def cancel(self) -> None:
        self._cancelled = True
        for ref in self.refs:
            self._ray.cancel(ref, force=True)

    def collect(self) -> Report:
        report = Report(spawned_at=self.spawned_at, first_kernel_at=float("inf"))
        failure = None
        for index, ref in enumerate(self.refs):
            try:
                part = self._ray.get(ref, timeout=config.COMPUTE_RAY_TIMEOUT_S)
            except Exception as exc:  # noqa: BLE001
                if not self._cancelled:
                    failure = failure or f"{type(exc).__name__}: {exc}"
                    self.cancel()
                continue
            report.partials[index] = part["partial"]
            report.workers[index] = WorkerStats(
                index, chunks=1, busy_s=part["ended"] - part["began"], node=part["node"]
            )
            report.first_kernel_at = min(report.first_kernel_at, part["began"])
            report.last_kernel_end = max(report.last_kernel_end, part["ended"])
        report.collected_at = time.time()
        report.cancelled = self._cancelled
        if report.first_kernel_at == float("inf"):
            report.first_kernel_at = report.last_kernel_end = report.collected_at
        if failure:
            raise RuntimeError(failure)
        return report
