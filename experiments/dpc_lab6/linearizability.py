"""D6.1: is the history of one register in etcd linearizable?

    uv run --project backend python experiments/dpc_lab6/linearizability.py

Several clients work with ONE key of etcd at the same time: write a value, read it, compare-and-swap. For every
operation the client notes the moment it was invoked and the moment the answer came (one monotonic clock). The
histories are checked by fitclub.coordination.linearizability (Wing and Gong with memoization).
  etcd         the clients talk to etcd directly: linearizable reads (the default of etcd)
  stale-cache  the same clients, but a read is answered from a copy of the value kept for 30 ms: a deliberately wrong
               register, the control: the check must find that it is not linearizable
The method is also tested on handcrafted histories (backend/tests/test_coordination.py).
"""

import sys
import threading
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "backend"))
import common as c  # noqa: E402

from fitclub.coordination.etcd import Etcd, b64  # noqa: E402
from fitclub.coordination.linearizability import Op, check  # noqa: E402

CLIENTS, OPS_PER_CLIENT, HISTORIES = 4, 12, 20
KEY = "/lab6/register"


class Register:
    def __init__(self, cache_s: float = 0.0) -> None:
        self.etcd = Etcd(c.ETCD, timeout_s=3.0)
        self.cache_s, self.cached, self.cached_at, self.lock = cache_s, None, 0.0, threading.Lock()

    def write(self, value: str) -> None:
        self.etcd.put(KEY, value)
        with self.lock:
            self.cached, self.cached_at = None, 0.0  # the writer forgets only ITS copy; the others keep theirs

    def read(self) -> str | None:
        with self.lock:
            if self.cache_s and self.cached_at and time.monotonic() - self.cached_at < self.cache_s:
                return self.cached
        stored = self.etcd.get(KEY)
        value = stored["value"] if stored else None
        with self.lock:
            self.cached, self.cached_at = value, time.monotonic()
        return value

    def cas(self, old: str | None, new: str) -> bool:
        compare = (
            {"key": b64(KEY), "target": "VALUE", "result": "EQUAL", "value": b64(old)}
            if old is not None
            else {"key": b64(KEY), "target": "CREATE", "result": "EQUAL", "create_revision": "0"}
        )
        reply = self.etcd.txn([compare], [{"request_put": {"key": b64(KEY), "value": b64(new)}}])
        return bool(reply.get("succeeded"))


def one_history(cache_s: float) -> list[Op]:
    etcd = Etcd(c.ETCD, timeout_s=3.0)
    etcd.delete(KEY)
    history: list[Op] = []
    guard = threading.Lock()
    start = threading.Barrier(CLIENTS)

    def client(name: str) -> None:
        register = Register(cache_s)
        known = None  # the value this client has seen last: the argument of its compare-and-swap
        start.wait()
        for step in range(OPS_PER_CLIENT):
            kind = ("write", "read", "read", "cas")[step % 4]
            value = f"{name}{step}"
            call = time.monotonic()
            if kind == "write":
                register.write(value)
                op = Op("write", call, time.monotonic(), arg=value, client=name)
            elif kind == "read":
                seen = register.read()
                known = seen
                op = Op("read", call, time.monotonic(), result=seen, client=name)
            else:
                ok = register.cas(known, value)
                op = Op("cas", call, time.monotonic(), arg=(known, value), result=ok, client=name)
            with guard:
                history.append(op)
            time.sleep(0.002 * (hash((name, step)) % 5))

    threads = [threading.Thread(target=client, args=(f"c{n}-",)) for n in range(CLIENTS)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    return history


def main() -> int:
    rows = []
    with c.experiment("linearizability") as (out, env):
        for label, cache in (("etcd", 0.0), ("stale-cache", 0.03)):
            for number in range(1, HISTORIES + 1):
                history = one_history(cache)
                began = time.monotonic()
                ok, _ = check(history, initial=None)
                rows.append({
                    "register": label, "history": number, "operations": len(history),
                    "reads": sum(o.kind == "read" for o in history), "writes": sum(o.kind == "write" for o in history),
                    "cas": sum(o.kind == "cas" for o in history), "linearizable": ok,
                    "check_ms": round((time.monotonic() - began) * 1000, 1),
                })  # fmt: skip
        c.write_csv(out / "histories.csv", rows)
        etcd_rows = [r for r in rows if r["register"] == "etcd"]
        control = [r for r in rows if r["register"] == "stale-cache"]
        summary = {
            "etcd": {"histories": len(etcd_rows), "linearizable": sum(r["linearizable"] for r in etcd_rows)},
            "stale-cache": {"histories": len(control), "linearizable": sum(r["linearizable"] for r in control)},
            "max_check_ms": max(r["check_ms"] for r in rows),
        }
        passed = summary["etcd"]["linearizable"] == HISTORIES and summary["stale-cache"]["linearizable"] < HISTORIES
        c.write_json(
            out / "summary.json",
            {
                "experiment": "dpc-lab6/linearizability",
                "environment": env,
                "clients": CLIENTS,
                "operations_per_client": OPS_PER_CLIENT,
                "summary": summary,
                "passed": passed,
            },
        )
        print(summary)
        return 0 if passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
