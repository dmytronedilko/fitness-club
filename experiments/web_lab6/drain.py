"""О6.3: what the processes do on SIGTERM.

A. api (app-a, directly on :8001): a request that waits for a row lock is started, then SIGTERM. We record: when
   `/ready` turns 503, that a request that arrives meanwhile is still served (the balancer needs a moment to notice),
   that the started request finishes with its committed result, when the process exits (code 0) and that after the
   exit the socket refuses connections - this, and not the readiness flag, is how the process stops accepting work.
B. worker: 60 enrollments produce 60 events; the worker is stopped (SIGTERM) in the middle of the stream and started
   again. Every event has exactly one row in processed_messages: nothing lost, nothing handled twice, offsets are
   committed only after the handler committed.
C. gateway: 20 clients are connected to gateway-a and gateway-b; gateway-a gets SIGTERM while notifications flow. Its
   clients see close code 1012 one slice after another (not at the same moment), come back through nginx and every
   client applies positions 1..N exactly once (О5.3 during an update).
"""

import asyncio
import importlib.util
import threading
import time
import uuid
from collections import Counter

import httpx
import psycopg
from common import APP_A, DB, REPO, WEB, Data6, auth, compose, experiment, psql, sh, wait_ready, write_json

spec = importlib.util.spec_from_file_location("lab5common", REPO / "experiments" / "web_lab5" / "common.py")
lab5 = importlib.util.module_from_spec(spec)
spec.loader.exec_module(lab5)


def container_state(service: str) -> tuple[str, str]:
    cid = compose("ps", "-aq", service, profiles=("core", "rt")).strip()
    state = sh("docker", "inspect", "-f", "{{.State.Status}} {{.State.ExitCode}}", cid).split()
    return state[0], state[1]


def part_api(data: Data6) -> dict:
    class_slow, class_free = data.gym_class(50), data.gym_class(50)
    user_slow, user_new = data.users(2)
    holder = psycopg.connect(DB, autocommit=False)
    holder.execute("SELECT 1 FROM gym_class WHERE id = %s FOR UPDATE", (class_slow,))  # the request will wait here
    answers: dict[str, object] = {}

    def slow_request() -> None:
        started = time.monotonic()
        response = httpx.post(
            f"{APP_A}/v1/enrollments", json={"class_id": class_slow},
            headers={**auth(user_slow), "Idempotency-Key": str(uuid.uuid4())}, timeout=30,
        )  # fmt: skip
        answers["slow"] = {"status": response.status_code, "seconds": round(time.monotonic() - started, 2)}

    thread = threading.Thread(target=slow_request, daemon=True)
    thread.start()
    time.sleep(0.7)
    term_at = time.monotonic()
    compose("kill", "-s", "SIGTERM", "app-a")
    ready_503_after = None
    while time.monotonic() - term_at < 5:
        try:
            if httpx.get(f"{APP_A}/ready", timeout=1).status_code == 503:
                ready_503_after = round(time.monotonic() - term_at, 3)
                break
        except httpx.HTTPError:
            break
    during = httpx.post(
        f"{APP_A}/v1/enrollments", json={"class_id": class_free},
        headers={**auth(user_new), "Idempotency-Key": str(uuid.uuid4())}, timeout=10,
    )  # fmt: skip
    answers["request_during_drain_status"] = during.status_code
    answers["connection_header_during_drain"] = during.headers.get("connection")
    time.sleep(0.3)
    still_running = container_state("app-a")[0] == "running"  # the slow request is still waiting: no exit yet
    holder.rollback()  # the lock is released: the waiting request proceeds and commits
    holder.close()
    thread.join(30)
    exited_after = None
    while time.monotonic() - term_at < 40:
        status, code = container_state("app-a")
        if status == "exited":
            exited_after = round(time.monotonic() - term_at, 2)
            break
        time.sleep(0.1)
    refused = False
    try:
        httpx.get(f"{APP_A}/health", timeout=1)
    except httpx.HTTPError:
        refused = True
    committed = int(
        psql(f"SELECT count(*) FROM enrollment WHERE user_id = '{user_slow}' AND class_id = '{class_slow}'")
    )
    result = {
        "ready_turned_503_after_s": ready_503_after,
        "process_kept_running_while_a_request_was_in_flight": still_running,
        "request_started_before_sigterm": answers["slow"],
        "its_result_is_committed_rows": committed,
        "request_arriving_during_the_linger": {
            "status": answers["request_during_drain_status"],
            "connection_header": answers["connection_header_during_drain"],
        },
        "process_exited_after_s": exited_after,
        "exit_code": container_state("app-a")[1],
        "socket_refuses_after_exit": refused,
    }  # fmt: skip
    compose("up", "-d", "--no-deps", "app-a")
    wait_ready(APP_A)
    result["passed"] = (
        ready_503_after is not None and ready_503_after < 1.0 and still_running
        and answers["slow"]["status"] == 201 and committed == 1 and result["exit_code"] == "0" and refused
    )  # fmt: skip
    return result


def part_worker(data: Data6) -> dict:
    class_id = data.gym_class(500)
    users = data.users(60)
    with httpx.Client(base_url=WEB, timeout=10) as http:
        for user in users:
            headers = {**auth(user), "Idempotency-Key": str(uuid.uuid4())}
            http.post("/v1/enrollments", json={"class_id": class_id}, headers=headers)
    events = f"SELECT id FROM outbox WHERE envelope #>> '{{data,class_id}}' = '{class_id}'"
    stopped_at = time.monotonic()
    compose("stop", "-t", "30", "worker")
    stop_seconds = round(time.monotonic() - stopped_at, 2)
    code = container_state("worker")[1]
    before = int(psql(f"SELECT count(DISTINCT event_id) FROM processed_messages WHERE event_id IN ({events})"))
    compose("start", "worker")
    total = int(psql(f"SELECT count(*) FROM outbox WHERE id IN ({events})"))
    deadline = time.monotonic() + 90
    handled = 0
    while time.monotonic() < deadline:
        handled = int(psql(f"SELECT count(DISTINCT event_id) FROM processed_messages WHERE event_id IN ({events})"))
        if handled >= total:
            break
        time.sleep(1)
    rows = int(psql(f"SELECT count(*) FROM processed_messages WHERE event_id IN ({events})"))
    handlers = int(psql(f"SELECT count(DISTINCT handler) FROM processed_messages WHERE event_id IN ({events})"))
    return {
        "events": total,
        "stopped_after_s": stop_seconds,
        "exit_code": code,
        "handled_before_stop": before,
        "handled_after_restart": handled,
        "processed_rows": rows,
        "handlers": handlers,
        "passed": code == "0" and handled == total and rows == total * handlers,
    }


async def part_gateway(data: Data6) -> dict:
    await asyncio.to_thread(lab5.gateways, data, restart=False)
    on_a, on_b = data.users(10), data.users(10)
    clients = [(u, lab5.client(u, gateway=lab5.WS_A)) for u in on_a] + [
        (u, lab5.client(u, gateway=lab5.WS_B)) for u in on_b
    ]
    for _, c in clients:
        await c.connect()
    stop = asyncio.Event()
    closed_at: dict[str, float] = {}
    close_code: dict[str, int] = {}

    async def keep(user: str, c) -> None:
        while not stop.is_set():
            if c.closed_with is not None and user not in closed_at:
                closed_at[user] = time.monotonic()
                close_code[user] = c.closed_with
            if not c.connected:
                try:
                    c.gateway = None
                    await c.reconnect()
                except Exception:  # noqa: BLE001
                    await asyncio.sleep(0.5)
            await asyncio.sleep(0.01)

    keepers = [asyncio.create_task(keep(u, c)) for u, c in clients]
    per_user, term = 30, {}

    async def terminate() -> None:
        await asyncio.sleep(2)
        term["at"] = time.monotonic()
        await asyncio.to_thread(lambda: compose("stop", "-t", "30", "gateway-a", profiles=("core", "rt")))
        term["stopped_after_s"] = round(time.monotonic() - term["at"], 2)

    killer = asyncio.create_task(terminate())
    await asyncio.gather(*(lab5.notify(u, per_user, rate=4) for u, _ in clients))
    await killer
    for _, c in clients:
        await c.wait_for(per_user, 60)
    stop.set()
    await asyncio.gather(*keepers)
    codes = Counter(close_code.get(u) for u in on_a)
    offsets = sorted(round(closed_at[u] - term["at"], 2) for u in on_a if u in closed_at)
    exactly_once = sum(1 for _, c in clients if [i["pos"] for i in c.items] == list(range(1, per_user + 1)))
    for _, c in clients:
        await c.close()
    code = container_state("gateway-a")[1]
    compose("up", "-d", "--no-deps", "gateway-a", profiles=("core", "rt"))
    await asyncio.to_thread(lab5.gateways, data, restart=False)
    return {
        "clients_on_gateway_a": 10, "close_codes_seen": {str(k): v for k, v in codes.items()},
        "close_offsets_after_sigterm_s": offsets, "gateway_exit_code": code,
        "gateway_stopped_after_s": term["stopped_after_s"], "clients_that_applied_1_to_N_exactly_once": exactly_once,
        "clients": len(clients), "notifications_per_user": per_user,
        "passed": codes.get(1012) == 10 and exactly_once == len(clients) and code == "0",
    }  # fmt: skip


def main() -> dict:
    with experiment("drain") as (data, out, env):
        report: dict = {"environment": env}
        report["api"] = part_api(data)
        report["worker"] = part_worker(data)
        report["gateway"] = asyncio.run(part_gateway(data))
        report["passed"] = all(report[k]["passed"] for k in ("api", "worker", "gateway"))
        write_json(out / "summary.json", report)
        return report


if __name__ == "__main__":
    import json

    print(json.dumps(main(), indent=2, ensure_ascii=False))
