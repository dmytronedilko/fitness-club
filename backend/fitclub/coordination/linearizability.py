"""Linearizability check of the history of ONE register (D6.1), the method of Wing and Gong with memoization.

An operation has the moment it was invoked and the moment its answer came back (`call`, `ret`, from one monotonic
clock). The history is linearizable if the operations can be put in one sequence such that
  1. the sequence is a correct history of a register (a read returns the value of the last write before it;
     before the first write the register holds `initial`; `cas(old, new)` succeeds only if the register holds `old`);
  2. if operation X returned before Y was invoked (`X.ret < Y.call`), then X is before Y in the sequence.
Operations that overlap in time may be placed in any order. An operation that did not return (a timeout) has
`ret = None`: it may have taken effect at any moment after `call`, or never.

The search is exponential in the worst case; the memo of (set of placed operations, value of the register) keeps
the histories of the experiment (tens of operations) fast.
"""

from dataclasses import dataclass
from typing import Any

INFINITY = float("inf")


@dataclass(frozen=True)
class Op:
    kind: str  # "write" | "read" | "cas"
    call: float
    ret: float | None
    arg: Any = None  # write: the value; cas: (old, new)
    result: Any = None  # read: the value seen; cas: True/False
    client: str = ""

    @property
    def end(self) -> float:
        return INFINITY if self.ret is None else self.ret


def _step(op: Op, value: Any) -> tuple[bool, Any]:
    """(the operation is legal with this value of the register, the value after it)."""
    if op.kind == "write":
        return True, op.arg
    if op.kind == "read":
        return op.result == value, value
    old, new = op.arg
    if op.ret is None:  # the answer is unknown: it either took effect or not; the caller tries both
        return value == old, new
    if op.result:
        return value == old, new
    return value != old, value


def check(history: list[Op], initial: Any = None) -> tuple[bool, list[Op] | None]:
    """(True, one legal sequence) or (False, None). Operations without an answer may be left out of the sequence."""
    ops = sorted(history, key=lambda o: o.call)
    n = len(ops)
    must = frozenset(i for i, o in enumerate(ops) if o.ret is not None)
    seen: set[tuple[frozenset[int], Any]] = set()

    def search(done: frozenset[int], value: Any, order: list[int]) -> list[int] | None:
        if must <= done:
            return order
        key = (done, repr(value))
        if key in seen:
            return None
        # an operation may go next only if no pending operation had returned before it was invoked
        horizon = min((ops[i].end for i in range(n) if i not in done), default=INFINITY)
        for i in range(n):
            if i in done or ops[i].call > horizon:
                continue
            legal, after = _step(ops[i], value)
            if legal and (found := search(done | {i}, after, [*order, i])) is not None:
                return found
        seen.add(key)
        return None

    found = search(frozenset(), initial, [])
    return (True, [ops[i] for i in found]) if found is not None else (False, None)
