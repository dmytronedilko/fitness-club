"""Runs every experiment of the finished labs one after another: `make experiments`.

The stand must be up (`make up`). Each script writes its numbers under results/.
"""

import json
import subprocess
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
RESULTS = HERE.parent / "results"

EXPERIMENTS = [
    ("web-lab2/invariant", "web_lab2/invariant.py"),
    ("web-lab2/lost-response", "web_lab2/lost_response.py"),
    ("web-lab2/offers", "web_lab2/offers.py"),
    ("web-lab2/rate-limit", "web_lab2/rate_limit.py"),
    ("web-lab2/resources", "web_lab2/resources.py"),
    ("web-lab2/explain", "web_lab2/explain.py"),
    ("web-lab2/compare", "web_lab2/compare.py"),
    ("web-lab3/access", "web_lab3/access.py"),
    ("web-lab3/csrf", "web_lab3/csrf.py"),
    ("web-lab3/jwt-revocation", "web_lab3/jwt_revocation.py"),
    ("web-lab3/login-limit", "web_lab3/login_limit.py"),
    ("web-lab3/oidc", "web_lab3/oidc.py"),
    ("web-lab4/publisher-fault", "web_lab4/publisher_fault.py"),
    ("web-lab4/worker-fault", "web_lab4/worker_fault.py"),
    ("web-lab4/duplicates", "web_lab4/duplicates.py"),
    ("web-lab4/outage", "web_lab4/outage.py"),
    ("web-lab4/skip-locked", "web_lab4/skip_locked.py"),
    ("web-lab4/polling", "web_lab4/polling.py"),
    ("web-lab4/trace", "web_lab4/trace.py"),
    ("web-lab5/delivery", "web_lab5/delivery.py"),
    ("web-lab5/logout", "web_lab5/logout.py"),
    ("web-lab5/positions", "web_lab5/positions.py"),
    ("web-lab5/gateway-fault", "web_lab5/gateway_fault.py"),
    ("web-lab5/routing", "web_lab5/routing.py"),
    ("web-lab5/heartbeat", "web_lab5/heartbeat.py"),
    ("web-lab5/slow-client", "web_lab5/slow_client.py"),
    ("web-lab5/connections", "web_lab5/connections.py"),
    ("web-lab5/retention", "web_lab5/retention.py"),
    ("dpc-lab1/overload", "dpc_lab1/overload.py"),
    ("dpc-lab1/race", "dpc_lab1/race.py"),
    ("dpc-lab1/shutdown", "dpc_lab1/shutdown.py"),
    ("dpc-lab1/little", "dpc_lab1/little.py"),
    ("dpc-lab1/models", "dpc_lab1/models.py"),
    ("dpc-lab2/accuracy", "dpc_lab2/accuracy.py"),
    ("dpc-lab2/speedup", "dpc_lab2/speedup.py"),
    ("dpc-lab2/shared-sum", "dpc_lab2/shared_sum.py"),
    ("dpc-lab2/summation", "dpc_lab2/summation.py"),
    ("dpc-lab2/distribution", "dpc_lab2/distribution.py"),
    ("dpc-lab2/richardson", "dpc_lab2/richardson.py"),
    ("dpc-lab2/monte-carlo", "dpc_lab2/monte_carlo.py"),
    ("dpc-lab2/histogram", "dpc_lab2/histogram.py"),
    ("dpc-lab2/cancel", "dpc_lab2/cancel.py"),
    ("dpc-lab3/effects", "dpc_lab3/effects.py"),
    ("dpc-lab3/after-effect", "dpc_lab3/after_effect.py"),
    ("dpc-lab3/in-flight", "dpc_lab3/in_flight.py"),
    ("dpc-lab3/idempotency", "dpc_lab3/idempotency.py"),
    ("dpc-lab3/backpressure", "dpc_lab3/backpressure.py"),
    ("dpc-lab3/actors-vs-tasks", "dpc_lab3/actors_vs_tasks.py"),
    ("dpc-lab3/ray-integral", "dpc_lab3/ray_integral.py"),
    ("dpc-lab4/dataset", "dpc_lab4/dataset.py"),
    ("dpc-lab4/report", "dpc_lab4/report.py"),
    ("dpc-lab4/skew", "dpc_lab4/skew.py"),
    ("dpc-lab4/broadcast", "dpc_lab4/broadcast.py"),
    ("dpc-lab4/partitions", "dpc_lab4/partitions.py"),
    ("dpc-lab4/publish", "dpc_lab4/publish.py"),
    ("dpc-lab4/executor-kill", "dpc_lab4/executor_kill.py"),
    ("dpc-lab5/dedup", "dpc_lab5/dedup.py"),
    ("dpc-lab5/windows", "dpc_lab5/windows.py"),
    ("dpc-lab5/watermark", "dpc_lab5/watermark.py"),
    ("dpc-lab5/recovery", "dpc_lab5/recovery.py"),
    ("dpc-lab5/panel-batch", "dpc_lab5/panel_batch.py"),
    ("dpc-lab5/sliding", "dpc_lab5/sliding.py"),
    ("dpc-lab5/sessions", "dpc_lab5/sessions.py"),
    ("web-lab6/rollout", "web_lab6/rollout.py"),
    ("web-lab6/rollback", "web_lab6/rollback.py"),
    ("web-lab6/drain", "web_lab6/drain.py"),
    ("web-lab6/canary", "web_lab6/canary.py"),
    ("dpc-lab6/transition", "dpc_lab6/transition.py"),
    ("dpc-lab6/fencing", "dpc_lab6/fencing.py"),
    ("dpc-lab6/linearizability", "dpc_lab6/linearizability.py"),
    ("dpc-lab6/lamport", "dpc_lab6/lamport.py"),
    ("dpc-lab6/integration", "dpc_lab6/integration.py"),
]


def main() -> int:
    only = sys.argv[1] if len(sys.argv) > 1 else ""
    failed = []
    for name, script in EXPERIMENTS:
        if only not in name:
            continue
        print(f"== {name}", flush=True)
        code = subprocess.run([sys.executable, str(HERE / script)]).returncode
        summary = RESULTS / name / "summary.json"
        passed = code == 0 and summary.exists() and json.loads(summary.read_text()).get("passed", False)
        print(f"== {name}: {'ok' if passed else 'NOT OK'}", flush=True)
        if not passed:
            failed.append(name)
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
