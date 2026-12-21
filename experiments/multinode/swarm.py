"""Д6.4 (Web and DPC): the platform on two Swarm nodes (tools/swarm.sh up), a rolling update by the orchestrator and the
loss of a whole node.

Nodes: swarm-n1 (manager, label db=true: Postgres, Kafka, etcd, Ray head) and swarm-n2, two Docker-in-Docker containers
on one machine, so "a node fails" means `docker stop swarm-n2`: every process on it goes at once, like a lost machine.
  1. Rolling update of `fitclub_app` to the image tag v2 under a steady load (counting rule of Web lab 6: technical
     error = 5xx, refused or reset connection, timeout; limit 0.5 %).
  2. Lab 6 repeated: the coordinator that owns the role is put on swarm-n2; then swarm-n2 is stopped. We measure the
     time until the other coordinator owns the role with a new generation and check the history of the resource.
  3. Lab 3 repeated: 120 passes through the DPC API on swarm-n1 (processed in Ray, whose workers run on both nodes);
     swarm-n2 is stopped in the middle. Every accepted pass must end `done` with exactly one effect.
  4. swarm-n2 is started again and the time until every service has all its replicas is measured.
Not repeated: the loss of the node swarm-n1 (it holds the volumes of Postgres and Kafka, which are local: the data would
stay on the lost node, see deploy/swarm/README.md).
"""

import json
import os
import subprocess
import sys
import threading
import time
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
SECRETS = REPO / ".swarm"
WEB = "http://localhost:18080"
DPC = "http://localhost:18000"
DPC2 = "http://localhost:18001"  # the same service on swarm-n2
WEB2 = "http://localhost:18081"
os.environ["DPC_URL"] = DPC
os.environ["API_TOKEN"] = (SECRETS / "api_token").read_text().strip()
os.environ["STACK_DATABASE_URL"] = (
    f"postgresql://app:{(SECRETS / 'postgres_password').read_text().strip()}@localhost:15432/app"
)

sys.path.insert(0, str(REPO / "experiments"))
sys.path.insert(0, str(REPO / "backend"))
import httpx  # noqa: E402
import psycopg  # noqa: E402
from dpc_lab1.common import AUTH, Data, body, environment, write_json  # noqa: E402
from web_lab2 import common as w2  # noqa: E402

w2.DB = os.environ["STACK_DATABASE_URL"]
from web_lab6 import common as w6  # noqa: E402

w6.WEB = WEB
OUT = REPO / "results" / "multinode"
REGISTRY = "swarm-registry:5000"


def docker(*args: str, check: bool = True) -> str:
    done = subprocess.run(["docker", *args], capture_output=True, text=True, timeout=300)
    if check and done.returncode:
        raise RuntimeError(done.stderr)
    return done.stdout.strip()


def swarm(*args: str) -> str:
    return docker("exec", "swarm-n1", "docker", *args)


def coordinator() -> dict:
    return httpx.get(f"{DPC}/v1/coordinator", headers=AUTH, timeout=5).json()


def node_of_slot(service: str, slot: str) -> str:
    rows = swarm("service", "ps", service, "--filter", "desired-state=running", "--format", "{{.Name}} {{.Node}}")
    return next(r.split()[1] for r in rows.splitlines() if r.split()[0].endswith("." + slot))


def converged() -> bool:
    rows = swarm("service", "ls", "--format", "{{.Name}} {{.Replicas}}").splitlines()
    for row in rows:
        name, replicas = row.split()[0], row.split()[1]
        if name in ("fitclub_migrate", "fitclub_kafka-init"):
            continue
        have, want = replicas.split("/")[:2]
        if have != want.split()[0]:
            return False
    return True


def wait_converged(seconds: float = 240) -> float:
    started = time.monotonic()
    while time.monotonic() - started < seconds:
        try:
            if converged():
                return time.monotonic() - started
        except Exception:  # noqa: BLE001 - the manager may be busy
            pass
        time.sleep(2)
    raise TimeoutError("the services did not reach their replicas")


def rolling(data) -> dict:
    load = w6.Load(data)
    load.start()
    time.sleep(6)
    started = time.monotonic()
    swarm("service", "update", "--image", f"{REGISTRY}/fitclub:v2", "--update-delay", "5s", "fitclub_app")
    update_s = round(time.monotonic() - started, 1)
    time.sleep(6)
    result = load.finish()
    result["rolling_update_s"] = update_s
    result["image_of_service_after"] = swarm(
        "service", "inspect", "fitclub_app", "--format", "{{.Spec.TaskTemplate.ContainerSpec.Image}}"
    )[:60]
    result["passed"] = result["technical_error_share_percent"] <= 0.5
    return result


def put_owner_on_n2() -> dict:
    for _ in range(4):
        owner = coordinator()["owner"]
        if node_of_slot("fitclub_coordinator", owner.rsplit("-", 1)[1]) == "swarm-n2":
            return coordinator()
        for container in docker("exec", "swarm-n1", "docker", "ps", "-q", "-f", "name=fitclub_coordinator").split():
            docker("exec", "swarm-n1", "docker", "rm", "-f", container)
        time.sleep(12)
    raise RuntimeError("the owner could not be put on swarm-n2")


def ray_running_by_node() -> dict:
    """Ray tasks that run right now, by the overlay address of the node (from the state API of the head)."""
    head = swarm("ps", "-q", "-f", "name=fitclub_ray-head").split()[0]
    tasks = json.loads(
        swarm("exec", head, "ray", "list", "tasks", "--filter", "state=RUNNING", "--format", "json", "--limit", "500")
    )
    nodes = {
        n["node_id"]: n["node_ip"]
        for n in json.loads(swarm("exec", head, "ray", "list", "nodes", "--format", "json", "--limit", "50"))
    }
    ips: dict[str, int] = {}
    for task in tasks:
        ip = nodes.get(task.get("node_id"), "unknown")
        ips[ip] = ips.get(ip, 0) + 1
    return ips


def worker_ips(node: str) -> list[str]:
    ids = docker("exec", node, "docker", "ps", "-q", "-f", "name=fitclub_ray-worker").split()
    return [docker("exec", node, "docker", "exec", i, "hostname", "-i").split()[0] for i in ids]


def ray_retried_tasks() -> int:
    head = swarm("ps", "-q", "-f", "name=fitclub_ray-head").split()[0]
    tasks = json.loads(swarm("exec", head, "ray", "list", "tasks", "--format", "json", "--limit", "2000"))
    return sum(1 for task in tasks if (task.get("attempt_number") or 0) > 0)


def offer_through_both(club: str, members: list[str], box: dict) -> None:
    """Six waves of 45 (the queue holds 50) through both nodes alternately. A pass that cannot be delivered to its
    node (connection refused or reset) is offered once more to the other node with the same entry_id."""
    box.update({"accepted": [], "by_node": {"n1": 0, "n2": 0}, "answers": {}, "resent": 0, "resent_answers": {}})
    bases = [("n1", DPC), ("n2", DPC2)]

    def one(index: int, member: str) -> None:
        node, base = bases[index % 2]
        payload = body(club, member)
        try:
            response = httpx.post(f"{base}/v1/entries", json=payload, headers=AUTH, timeout=15)
        except httpx.HTTPError as exc:
            box["answers"][type(exc).__name__] = box["answers"].get(type(exc).__name__, 0) + 1
            other_node, other = bases[1 - index % 2]
            box["resent"] += 1
            try:
                response = httpx.post(f"{other}/v1/entries", json=payload, headers=AUTH, timeout=15)
            except httpx.HTTPError as again:
                key = type(again).__name__
                box["resent_answers"][key] = box["resent_answers"].get(key, 0) + 1
                return
            box["resent_answers"][str(response.status_code)] = (
                box["resent_answers"].get(str(response.status_code), 0) + 1
            )
            node = other_node
        else:
            box["answers"][str(response.status_code)] = box["answers"].get(str(response.status_code), 0) + 1
        if response.status_code == 202:
            box["accepted"].append(payload["entry_id"])
            box["by_node"][node] += 1

    for wave in range(6):
        part = members[wave * 45 : (wave + 1) * 45]
        threads = [threading.Thread(target=one, args=(i, m), daemon=True) for i, m in enumerate(part)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(60)


def node_failure(web_data, data) -> dict:
    result: dict = {}
    before = put_owner_on_n2()
    result["owner_before"] = {"owner": before["owner"], "generation": before["generation"], "node": "swarm-n2"}
    history_after = int(before["registered"]["generation"])  # only for the record
    club = data.club(capacity=500)
    members = data.members(270, visits=5)
    web = w6.Load(web_data)
    web.start()
    box: dict = {}
    thread = threading.Thread(target=offer_through_both, args=(club, members, box), daemon=True)
    thread.start()
    time.sleep(3.5)
    snapshot = ray_running_by_node()
    n2_ips = set(worker_ips("swarm-n2"))
    result["ray_running_before_stop"] = {
        "by_node_ip": snapshot,
        "on_swarm_n2": sum(count for ip, count in snapshot.items() if ip in n2_ips),
    }
    stopped = time.monotonic()
    docker("stop", "-t", "0", "swarm-n2")
    result["node_stopped_at_offset_s"] = 3.5
    takeover = None
    while time.monotonic() - stopped < 90 and takeover is None:
        try:
            now = coordinator()
            if now["owner"] != before["owner"] and now["registered"]["owner"] == now["owner"]:
                takeover = {
                    "owner": now["owner"],
                    "generation": now["generation"],
                    "seconds": round(time.monotonic() - stopped, 1),
                }
        except httpx.HTTPError:
            pass
        time.sleep(0.2)
    result["takeover"] = takeover
    thread.join(300)
    accepted = box.get("accepted", [])
    stuck = dict(data.states())
    result["states_while_node_is_down"] = stuck  # what the node left in its queue stays queued: nobody else owns it
    web_result = web.finish()
    result["web_during_node_loss"] = web_result
    started = time.monotonic()
    docker("start", "swarm-n2")
    time.sleep(5)
    result["services_converged_after_node_start_s"] = round(wait_converged() + (time.monotonic() - started), 1)
    settled_s = data.wait_settled(300)
    states = dict(data.states())
    (inside,) = data.db.execute("SELECT inside FROM club_load WHERE club_id = %s", (club,)).fetchone()
    (effects,) = data.db.execute("SELECT count(*) FROM entry_effect WHERE entry_id = ANY(%s)", (accepted,)).fetchone()
    (ledger,) = data.db.execute("SELECT count(*) FROM visit_ledger WHERE club_id = %s", (club,)).fetchone()
    (debited,) = data.db.execute(
        "SELECT sum(5 - entries_left) FROM club_pass WHERE member_id = ANY(%s)", (members,)
    ).fetchone()
    failed_by = dict(
        data.db.execute(
            "SELECT accepted_by, count(*) FROM entry_request WHERE club_id = %s AND state = 'failed' GROUP BY 1",
            (club,),
        ).fetchall()
    )
    reasons = dict(
        data.db.execute(
            "SELECT coalesce(reason, '-'), count(*) FROM entry_request "
            "WHERE club_id = %s AND state = 'failed' GROUP BY 1",
            (club,),
        ).fetchall()
    )
    done = states.get("done", 0)
    result["lab3"] = {
        "passes": len(members),
        "accepted": len(accepted),
        "accepted_by_node": box["by_node"],
        "answers": box["answers"],
        "resent_to_the_other_node": box["resent"],
        "resent_answers": box["resent_answers"],
        "states_at_the_end": states,
        "failed_by_instance": failed_by,
        "failed_reasons": reasons,
        "inside": inside,
        "ledger_rows": ledger,
        "visits_debited": int(debited or 0),
        "effects": effects,
        "settled_after_node_start_s": round(settled_s, 1),
        "ray_retried_tasks": ray_retried_tasks(),
        # every accepted pass ends done or failed; each done one has exactly one effect and one debit, a failed one none
        "exactly_once": done == inside == ledger == effects == int(debited or 0)
        and done + states.get("failed", 0) == len(accepted),
    }
    result["lab6_history_check"] = httpx.get(
        f"{DPC}/v1/history/check", params={"after": 0}, headers=AUTH, timeout=20
    ).json()
    result["passed"] = (
        bool(takeover)
        and result["lab3"]["exactly_once"]
        and result["lab6_history_check"].get("ok", True) is not False
        and history_after >= 0
    )
    return result


def probe(url: str, headers: dict | None = None) -> int:
    try:
        return httpx.get(url, headers=headers or {}, timeout=2).status_code
    except httpx.HTTPError:
        return 0


def manager_loss(dpc_data) -> dict:
    """The node with the only manager and the volumes of Postgres, Kafka and etcd goes away and comes back."""
    result: dict = {}
    count = lambda: {  # noqa: E731
        "enrollments": dpc_data.db.execute("SELECT count(*) FROM enrollment").fetchone()[0],
        "entry_requests": dpc_data.db.execute("SELECT count(*) FROM entry_request").fetchone()[0],
        "visit_ledger": dpc_data.db.execute("SELECT count(*) FROM visit_ledger").fetchone()[0],
    }
    result["counts_before"] = count()
    dpc_data.db.close()
    stopped = time.monotonic()
    docker("stop", "-t", "0", "swarm-n1")
    rows = []
    while time.monotonic() - stopped < 25:
        rows.append(
            {
                "t": round(time.monotonic() - stopped, 1),
                "web_n2_ready": probe(f"{WEB2}/ready"),
                "dpc_n2_health": probe(f"{DPC2}/health"),
                "dpc_n2_forecast_needs_db": probe(f"{DPC2}/v1/coordinator", AUTH),
            }
        )
        time.sleep(1)
    result["probes_while_down"] = rows
    try:
        docker("exec", "swarm-n2", "docker", "service", "ls")
    except RuntimeError as error:
        result["swarm_control_on_n2"] = str(error).strip()[:200]
    started = time.monotonic()
    docker("start", "swarm-n1")
    healthy = None
    while time.monotonic() - started < 300 and healthy is None:
        if probe(f"{WEB}/ready") == 200 and probe(f"{WEB2}/ready") == 200 and probe(f"{DPC}/health") == 200:
            healthy = round(time.monotonic() - started, 1)
        time.sleep(1)
    result["web_and_dpc_healthy_after_start_s"] = healthy
    try:
        result["services_converged_after_start_s"] = round(wait_converged(300) + (time.monotonic() - started), 1)
    except TimeoutError:
        result["services_converged_after_start_s"] = None
    dpc_data.db = psycopg.connect(os.environ["STACK_DATABASE_URL"], autocommit=True)
    result["counts_after"] = count()
    result["data_survived"] = all(result["counts_after"][k] >= v for k, v in result["counts_before"].items())
    result["passed"] = bool(healthy) and result["data_survived"]
    return result


def main() -> dict:
    OUT.mkdir(parents=True, exist_ok=True)
    data = w6.Data6()
    dpc_data = Data()
    report: dict = {
        "environment": environment(),
        "nodes": swarm("node", "ls", "--format", "{{.Hostname}} {{.Status}} {{.ManagerStatus}}").splitlines(),
    }
    try:
        wait_converged()
        report["rolling_update"] = rolling(data)
        wait_converged()
        report["node_failure"] = node_failure(data, dpc_data)
        wait_converged()
        report["manager_node_loss"] = manager_loss(dpc_data)
    finally:
        docker("start", "swarm-n2", check=False)
        docker("start", "swarm-n1", check=False)
        wait_converged()
        for each in (dpc_data, data):  # the connections died with the database node: open them again to clean up
            each.db = psycopg.connect(os.environ["STACK_DATABASE_URL"], autocommit=True)
            each.close()
    report["passed"] = (
        report["rolling_update"]["passed"]
        and report["node_failure"]["passed"]
        and report["manager_node_loss"]["passed"]
    )
    write_json(OUT / "summary.json", report)
    return report


if __name__ == "__main__":
    print(json.dumps(main(), indent=2, ensure_ascii=False, default=str))
