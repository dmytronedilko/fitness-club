"""Parts of one computation in separate processes.

Processes, not threads: a loop in Python holds the GIL, so threads would not use a second core.
The processes have no common memory, so every part returns a partial result and the caller joins
them; what is shared on purpose (the cancel signal, the shared sum of experiment O2.4, the counter
of the next chunk) lives in `multiprocessing` primitives that are handed to a process at its start.

A run has `workers` processes and a list of chunks. Static: process k computes chunk k, the chunks
are as many as the processes. Dynamic: the chunks are many and smaller, a process that has finished
takes the next one from a shared counter, so a slow part does not hold the others.
"""

import multiprocessing
import queue
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from multiprocessing.context import BaseContext
from multiprocessing.process import BaseProcess
from typing import Any

from ..platform import config

CHUNKS_PER_WORKER = 16  # dynamic: how many chunks one process takes on average
JOIN_TIMEOUT_S = 2.0


class Control:
    """What the processes of one run share. Created by the caller, inherited at the start of a process."""

    def __init__(self, ctx: BaseContext) -> None:
        self.cancel = ctx.Event()
        self.shared = ctx.RawValue("d", 0.0)  # the shared sum, without any lock of its own
        self.lock = ctx.Lock()
        self.next_chunk = ctx.Value("i", 0)

    def add_shared(self, value: float, locked: bool) -> None:
        if locked:
            with self.lock:
                self.shared.value += value
        else:
            self.shared.value += value  # read, add, write: another process can write in between


Kernel = Callable[[Any, Any, Control], Any]


def context() -> BaseContext:
    return multiprocessing.get_context(config.COMPUTE_START_METHOD)


def _worker(
    kernel: Kernel, args: Any, chunks: list[Any], worker: int, dynamic: bool, control: Control, out: Any
) -> None:
    """The body of a process: take chunks, compute, send (index, partial, start, end); at the end say goodbye."""
    began = time.monotonic()
    try:
        while not control.cancel.is_set():
            if dynamic:
                with control.next_chunk.get_lock():
                    index = control.next_chunk.value
                    control.next_chunk.value = index + 1
            else:
                index = worker
            if index >= len(chunks):
                break
            started = time.monotonic()
            partial = kernel(args, chunks[index], control)
            out.put(("part", index, partial, started, time.monotonic(), worker))
            if not dynamic:
                break
    except BaseException as exc:  # noqa: BLE001 - whatever happened, the caller must hear about it
        out.put(("error", f"{type(exc).__name__}: {exc}"))
    finally:
        out.put(("exit", worker, began, time.monotonic()))


@dataclass
class WorkerStats:
    worker: int
    chunks: int = 0
    busy_s: float = 0.0
    node: str | None = None  # the host of a part that ran in Ray


@dataclass
class Report:
    """What a finished run knows about itself. Times are `time.monotonic()` seconds, the same clock in every process."""

    partials: dict[int, Any] = field(default_factory=dict)
    workers: dict[int, WorkerStats] = field(default_factory=dict)
    spawned_at: float = 0.0
    first_kernel_at: float = 0.0
    last_kernel_end: float = 0.0
    collected_at: float = 0.0
    cancelled: bool = False

    @property
    def start_s(self) -> float:
        return max(self.first_kernel_at - self.spawned_at, 0.0)

    @property
    def compute_s(self) -> float:
        return max(self.last_kernel_end - self.first_kernel_at, 0.0)

    @property
    def collect_s(self) -> float:
        return max(self.collected_at - self.last_kernel_end, 0.0)


class Run:
    """Started processes of one computation."""

    def __init__(self, kernel: Kernel, args: Any, chunks: list[Any], workers: int, dynamic: bool) -> None:
        self.ctx = context()
        self.control = Control(self.ctx)
        self.out = self.ctx.Queue()
        self.workers = workers
        self.spawned_at = time.monotonic()
        self.processes: list[BaseProcess] = [
            self.ctx.Process(
                target=_worker,
                args=(kernel, args, chunks, k, dynamic, self.control, self.out),
                name=f"compute-part-{k}",
                daemon=True,
            )
            for k in range(workers)
        ]
        for process in self.processes:
            process.start()

    def active(self) -> int:
        """Processes that are still running: after a cancel this goes to zero."""
        return sum(process.is_alive() for process in self.processes)

    def cancel(self) -> None:
        self.control.cancel.set()

    def collect(self) -> Report:
        """Wait for every process to say goodbye, then join them. Raises RuntimeError if a part failed."""
        report = Report(spawned_at=self.spawned_at, first_kernel_at=float("inf"))
        for k in range(self.workers):
            report.workers[k] = WorkerStats(k)
        goodbyes, failure = 0, None
        while goodbyes < self.workers:
            try:
                message = self.out.get(timeout=0.05)
            except queue.Empty:
                if all(not process.is_alive() for process in self.processes) and self.out.empty():
                    failure = failure or "a process ended without a goodbye"
                    break
                continue
            if message[0] == "part":
                _, index, partial, started, ended, worker = message
                report.partials[index] = partial
                stats = report.workers[worker]
                stats.chunks += 1
                stats.busy_s += ended - started
                report.first_kernel_at = min(report.first_kernel_at, started)
                report.last_kernel_end = max(report.last_kernel_end, ended)
            elif message[0] == "error":
                failure = failure or message[1]
                self.control.cancel.set()
            else:
                goodbyes += 1
        report.collected_at = time.monotonic()
        self.close()
        report.cancelled = self.control.cancel.is_set()
        if report.first_kernel_at == float("inf"):
            report.first_kernel_at = report.last_kernel_end = report.collected_at
        if failure:
            raise RuntimeError(failure)
        return report

    def close(self) -> None:
        deadline = time.monotonic() + JOIN_TIMEOUT_S
        for process in self.processes:
            process.join(max(deadline - time.monotonic(), 0.0))
            if process.is_alive():
                process.terminate()
                process.join()
        self.out.close()


def run_chunks(kernel: Kernel, args: Any, chunks: list[Any], workers: int, dynamic: bool) -> Report:
    return Run(kernel, args, chunks, workers, dynamic).collect()
