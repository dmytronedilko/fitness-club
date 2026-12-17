"""The integral of λ(t) in processes: the parts, the three modes of the sum, the result with its error."""

import time
from dataclasses import dataclass
from typing import Any

from . import integral
from .integral import Accumulator, Spec
from .parallel import CHUNKS_PER_WORKER, Control, Run
from .ray_parallel import RayRun

MODES = ("local", "lock", "none")
DISTRIBUTIONS = ("static", "dynamic")


@dataclass(frozen=True, slots=True)
class Plan:
    """How the work is divided between processes and how the partial sums are joined."""

    spec: Spec
    workers: int
    mode: str = "local"  # local: every part sums by itself; lock / none: one shared sum with / without a lock
    distribution: str = "static"
    backend: str = "processes"  # processes: this host; ray: tasks on the nodes of the cluster


def chunks_of(plan: Plan) -> list[tuple[int, int, bool]]:
    parts = plan.workers if plan.distribution == "static" else plan.workers * CHUNKS_PER_WORKER
    ranges = integral.split(plan.spec.n, parts, plan.spec.align)
    return [(lo, hi, index == len(ranges) - 1) for index, (lo, hi) in enumerate(ranges)]


def kernel(args: tuple[Spec, str], chunk: tuple[int, int, bool], control: Control) -> float | None:
    """The sum of the terms of nodes lo ≤ i < hi, looking at the cancel signal after every portion."""
    spec, mode = args
    lo, hi, last = chunk
    accumulator = Accumulator(spec.order)
    fold = integral.FOLDS[spec.order]
    for start in range(lo, hi, spec.portion):
        if control.cancel.is_set():
            return None
        values = integral.terms(spec, start, min(start + spec.portion, hi))
        accumulator.add(values)
        if mode != "local":
            control.add_shared(fold(values), locked=mode == "lock")
    if last:
        values = integral.terms_of_end(spec)
        accumulator.add(values)
        if mode != "local" and values:
            control.add_shared(fold(values), locked=mode == "lock")
    return accumulator.result()


def start(plan: Plan) -> Run | RayRun:
    if plan.backend == "ray":
        return RayRun(plan.spec, chunks_of(plan))
    return Run(kernel, (plan.spec, plan.mode), chunks_of(plan), plan.workers, plan.distribution == "dynamic")


def finish(plan: Plan, run: Run | RayRun, began: float) -> dict[str, Any] | None:
    """Wait for the processes and make the answer; None if the run was cancelled."""
    report = run.collect()
    if report.cancelled:
        return None
    spec = plan.spec
    joined_at = time.monotonic()
    parts = [report.partials[index] for index in sorted(report.partials)]
    local = integral.combine(spec.order, parts) * integral.scale(spec)
    shared = run.control.shared.value * integral.scale(spec)
    value = local if plan.mode == "local" else shared
    exact = integral.reference(spec.a, spec.b, spec.base, spec.peak)
    bound = integral.tolerance(spec)
    error = abs(value - exact) / abs(exact)
    ended = time.monotonic()
    return {
        "value": value,
        "reference": exact,
        "error": error,
        "abs_error": abs(value - exact),
        "tolerance": bound,
        "within_tolerance": error <= bound,
        "method_error_bound": integral.method_error_bound(spec) / abs(exact),
        "rounding_error_bound": integral.rounding_error_bound(spec),
        "wall_s": ended - began,
        "workers": plan.workers,
        "n": spec.n,
        "method": spec.method,
        "order": spec.order,
        "mode": plan.mode,
        "distribution": plan.distribution,
        "backend": plan.backend,
        "phases": {
            "start_s": report.start_s,  # from creating the processes to the first node computed
            "compute_s": report.compute_s,  # from the first node computed to the last
            "collect_s": report.collect_s,  # sending the sums back, joining the processes
            "merge_s": ended - joined_at,  # joining the sums and comparing with the reference
        },
        "busy": [
            {"worker": stats.worker, "chunks": stats.chunks, "busy_s": stats.busy_s}
            | ({"node": stats.node} if stats.node else {})
            for stats in report.workers.values()
        ],
        # what the shared sum lost: zero for `local` and `lock`, positive for `none`
        "lost_sum": local - shared if plan.mode != "local" else None,
    }


def integrate(plan: Plan) -> dict[str, Any]:
    """Blocking: start the processes of the plan and wait for the answer (for tests and experiments)."""
    began = time.monotonic()
    result = finish(plan, start(plan), began)
    assert result is not None  # nobody can cancel a run that nobody else holds
    return result


def extrapolate(first: dict[str, Any], second: dict[str, Any], plan: Plan) -> dict[str, Any]:
    """Richardson: from the results for n and 2n of a rule of order p, (2ᵖ·I(2n) − I(n)) / (2ᵖ − 1)."""
    p = integral.ORDER_OF_METHOD[plan.spec.method]
    value = (2**p * second["value"] - first["value"]) / (2**p - 1)
    exact = first["reference"]
    return {
        "value": value,
        "error": abs(value - exact) / abs(exact),
        "order": p,
        "n": [first["n"], second["n"]],
        "values": [first["value"], second["value"]],
        "errors": [first["error"], second["error"]],
    }
