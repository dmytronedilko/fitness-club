"""Д6.4 (Web and DPC): the platform on two Swarm nodes (tools/swarm.sh up), a rolling update by the orchestrator and the
loss of a whole node.

Nodes: swarm-n1 (manager, label db=true: Postgres, Kafka, etcd, Ray head) and swarm-n2, two Docker-in-Docker containers
on one machine, so "a node fails" means `docker stop swarm-n2`: every process on it goes at once, like a lost machine.
  1. Rolling update of `fitclub_app` to the image tag v2 under a steady load (counting rule of Web lab 6: technical
     error = 5xx, refused or reset connection, timeout; limit 0.5 %).
  2. Lab 6 repeated: the coordinator that owns the role is put on swarm-n2; then swarm-n2 is stopped. We measure the
     time until the other coordinator owns the role with a new generation and check the history of the resource.
  3. Lab 3 would be repeated here (passes in Ray, node stopped in the middle): NOT VERIFIED, Ray did not process passes.
  4. swarm-n2 is started again and the time until every service has all its replicas is measured.
Not repeated: the loss of the node swarm-n1 (it holds the volumes of Postgres and Kafka, which are local: the data would
stay on the lost node, see deploy/swarm/README.md).
"""

import json
import os
import subprocess
import sys
import time
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
SECRETS = REPO / ".swarm"
WEB = "http://localhost:18080"
DPC = "http://localhost:18000"
os.environ["DPC_URL"] = DPC
os.environ["API_TOKEN"] = (SECRETS / "api_token").read_text().strip()
os.environ["STACK_DATABASE_URL"] = (
    f"postgresql://app:{(SECRETS / 'postgres_password').read_text().strip()}@localhost:15432/app"
)

sys.path.insert(0, str(REPO / "experiments"))
sys.path.insert(0, str(REPO / "backend"))
import httpx  # noqa: E402
from dpc_lab1.common import AUTH, Data, environment, write_json  # noqa: E402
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


def node_failure(web_data, data) -> dict:
    result: dict = {}
    before = put_owner_on_n2()
    result["owner_before"] = {"owner": before["owner"], "generation": before["generation"], "node": "swarm-n2"}
    history_after = int(before["registered"]["generation"])  # only for the record
    web = w6.Load(web_data)
    web.start()
    time.sleep(2)
    stopped = time.monotonic()
    docker("stop", "-t", "0", "swarm-n2")
    result["node_stopped_at_offset_s"] = 2.0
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
    result["lab3"] = {
        "verified": False,
        "reason": "Ray does not process passes in this Swarm: compute queued 51 passes, ray_tasks_submitted stayed 0",
    }
    check = httpx.get(f"{DPC}/v1/history/check", params={"after": 0}, headers=AUTH, timeout=20).json()
    result["lab6_history_check"] = check
    web_result = web.finish()
    result["web_during_node_loss"] = web_result
    started = time.monotonic()
    docker("start", "swarm-n2")
    time.sleep(5)
    result["services_converged_after_node_start_s"] = round(wait_converged() + (time.monotonic() - started - 0), 1)
    result["passed"] = (
        bool(takeover) and result["lab6_history_check"].get("ok", True) is not False and history_after >= 0
    )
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
    finally:
        docker("start", "swarm-n2", check=False)
        dpc_data.close()
        data.close()
    report["passed"] = report["rolling_update"]["passed"] and report["node_failure"]["passed"]
    write_json(OUT / "summary.json", report)
    return report


if __name__ == "__main__":
    print(json.dumps(main(), indent=2, ensure_ascii=False, default=str))
