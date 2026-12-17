"""Code that runs on the nodes of Ray (DPC lab 3). Imported by the executors, so it needs only `ray` and `httpx`.

An executor does the slow call and hands the effect over to the receiver of the DPC API. It does not
touch the database. The key of the effect is the `entry_id` that came with the task, so every attempt
of the same task delivers the same effect. The controlled failure `after_effect_before_ack` sits
between the answer of the receiver and the end of the task: the executor dies when the effect is
already recorded, Ray runs the task again, and the receiver answers with the stored decision.
"""

import socket
import time
from typing import Any

import httpx
import ray

from ..platform import config
from ..platform.faults import fault

_client: httpx.Client | None = None


def _receiver() -> httpx.Client:
    """One connection pool per executor process: tasks of the same worker process reuse it."""
    global _client
    if _client is None:
        _client = httpx.Client(
            base_url=config.RECEIVER_URL,
            headers={"Authorization": f"Bearer {config.API_TOKEN}"},
            timeout=config.RECEIVER_TIMEOUT_S,
        )
    return _client


def deliver(entry_id: str, slow_ms: float) -> dict[str, Any]:
    """The whole work of one pass: the slow membership check, then the effect to the receiver."""
    time.sleep(slow_ms / 1000)  # the slow call: nothing is held while it lasts
    answer = _receiver().put(f"/v1/effects/{entry_id}", json={"check_ms": slow_ms})
    if answer.status_code == 409:
        # the request was closed by somebody else; trying again cannot change that
        return {"entry_id": entry_id, "decision": "closed", "reason": None, "replayed": False}
    answer.raise_for_status()  # anything else is retried by Ray: the key is the same
    fault("after_effect_before_ack")
    return {**answer.json(), "node": socket.gethostname()}


@ray.remote(num_cpus=0.1)
def entry_task(entry_id: str, slow_ms: float) -> dict[str, Any]:
    return deliver(entry_id, slow_ms)


@ray.remote(num_cpus=0.1)
class EntryActor:
    """The same work in an actor: the process lives between calls and keeps the connection to the receiver."""

    def __init__(self) -> None:
        self.handled = 0

    def handle(self, entry_id: str, slow_ms: float) -> dict[str, Any]:
        result = deliver(entry_id, slow_ms)
        self.handled += 1
        return result


@ray.remote(num_cpus=1)
def integral_part(spec: Any, chunk: tuple[int, int, bool]) -> dict[str, Any]:
    """One part of the integral of lab 2 on a node. Times are wall-clock: nodes share no monotonic clock."""
    from . import integral
    from .integral import Accumulator

    began = time.time()
    lo, hi, last = chunk
    accumulator = Accumulator(spec.order)
    for start in range(lo, hi, spec.portion):
        accumulator.add(integral.terms(spec, start, min(start + spec.portion, hi)))
    if last:
        accumulator.add(integral.terms_of_end(spec))
    return {"partial": accumulator.result(), "began": began, "ended": time.time(), "node": socket.gethostname()}
