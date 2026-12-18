"""Д6.2 and Д6.3: a canary of the new version for part of the traffic, and the flag service.

Canary. app-a and app-b run the previous version (`fitclub:v0.4`), `app-canary` runs the new one (header
`X-App-Version: v0.5-canary`). nginx sends CANARY_WEIGHT percent of the clients to the canary; the choice is made by
the hash of the Authorization header + address, so a client stays on one version. 200 clients (JWT) send 5 requests
each at weight 20; we count the share of clients, the answers by `X-Pool` and the errors per pool. Then the weight 0
(rollback of the canary without touching the main pool) and 100 (everybody on the new version).

Flags. The flag lives in the separate service flagd (OFREP). We stop the service: an instance keeps the last known
value; a NEW instance that cannot ask the service uses the default of its environment (`off`); when the service
comes back the value is read again without a restart.
"""

import time
import uuid
from collections import Counter

import httpx
from common import (
    APP_A,
    WEB,
    Data6,
    auth,
    compose,
    experiment,
    flag_file,
    previous_image,
    recreate_apps,
    wait_ready,
    write_json,
)  # fmt: skip

from fitclub.web import tokens

PROFILES = ("core", "extras")


def nginx(weight: int) -> None:
    compose("up", "-d", "--no-deps", "--force-recreate", "nginx", env={"CANARY_WEIGHT": str(weight)}, profiles=PROFILES)
    for _ in range(40):
        try:
            if httpx.get(f"{WEB}/health", timeout=2).status_code == 200:
                return
        except httpx.HTTPError:
            pass
        time.sleep(0.25)


def traffic(users: list[str], per_user: int = 5) -> dict:
    pools: Counter[str] = Counter()
    versions: Counter[str] = Counter()
    clients_on: dict[str, set[str]] = {"app": set(), "canary": set()}
    errors: Counter[str] = Counter()
    with httpx.Client(base_url=WEB, timeout=10) as http:
        for user in users:
            headers = {"Authorization": "Bearer " + tokens.issue(user)[0]}
            for _ in range(per_user):
                response = http.get("/v1/classes", headers=headers)
                pool = response.headers.get("x-pool", "?")
                pools[pool] += 1
                versions[response.headers.get("x-app-version", "none")] += 1
                clients_on.setdefault(pool, set()).add(user)
                if response.status_code >= 500:
                    errors[pool] += 1
    total = sum(pools.values())
    return {
        "requests": total,
        "by_pool": dict(pools),
        "canary_share_of_requests_percent": round(100 * pools["canary"] / total, 1),
        "canary_share_of_clients_percent": round(100 * len(clients_on["canary"]) / len(users), 1),
        "clients_seen_on_both_pools": len(clients_on["app"] & clients_on["canary"]),
        "app_versions": dict(versions),
        "errors_5xx_by_pool": dict(errors),
    }


def paired(user: str, partner: str, class_id: str, base: str = WEB) -> int:
    headers = {**auth(user), "Idempotency-Key": str(uuid.uuid4())}
    body = {"class_id": class_id, "partner_user_id": partner}
    return httpx.post(f"{base}/v1/enrollments", json=body, headers=headers, timeout=10).status_code


def canary(data: Data6) -> dict:
    users = data.users(200)
    result: dict = {}
    recreate_apps("v0.4")
    compose(
        "up",
        "-d",
        "--no-deps",
        "--no-build",
        "app-canary",
        env={"CANARY_TAG": "dev", "CANARY_VERSION": "v0.5-canary"},
        profiles=PROFILES,
    )
    wait_ready("http://localhost:8002")
    time.sleep(3)
    nginx(20)
    result["weight_20"] = traffic(users)
    nginx(0)
    result["weight_0_rollback_of_the_canary"] = traffic(users[:40])
    nginx(100)
    result["weight_100"] = traffic(users[:40])
    nginx(0)
    w = result["weight_20"]
    result["passed"] = (
        10 <= w["canary_share_of_clients_percent"] <= 30
        and w["clients_seen_on_both_pools"] == 0
        and "v0.5-canary" in w["app_versions"]
        and not w["errors_5xx_by_pool"]
        and result["weight_0_rollback_of_the_canary"]["by_pool"].get("canary", 0) == 0
        and result["weight_100"]["by_pool"].get("app", 0) == 0
    )
    return result


def flags(data: Data6) -> dict:
    recreate_apps("dev")
    flag_file("on")
    time.sleep(4)
    user, partner = data.users(2)
    class_id = data.gym_class(50)
    result: dict = {"service_up": paired(user, partner, class_id, APP_A)}
    compose("stop", "flags", profiles=PROFILES)
    time.sleep(3)
    result["service_down_same_instance_last_known_value"] = paired(user, partner, data.gym_class(50), APP_A)
    compose("up", "-d", "--no-deps", "--force-recreate", "--no-build", "app-a", profiles=PROFILES)
    wait_ready(APP_A)
    result["service_down_new_instance_default"] = paired(user, partner, data.gym_class(50), APP_A)
    compose("start", "flags", profiles=PROFILES)
    started = time.monotonic()
    status = 0
    while time.monotonic() - started < 30 and status != 201:
        status = paired(user, partner, data.gym_class(50), APP_A)
        time.sleep(0.25)
    result["service_back_after_s"] = round(time.monotonic() - started, 2)
    result["service_back_status"] = status
    flag_file("off")
    switched = time.monotonic()
    status = 201
    while time.monotonic() - switched < 30 and status == 201:
        status = paired(user, partner, data.gym_class(50), APP_A)
        time.sleep(0.2)
    result["switched_off_in_file_effective_after_s"] = round(time.monotonic() - switched, 2)
    result["switched_off_status"] = status
    flag_file("on")
    result["passed"] = (
        result["service_up"] == 201
        and result["service_down_same_instance_last_known_value"] == 201
        and result["service_down_new_instance_default"] == 409
        and result["service_back_status"] == 201
        and result["switched_off_status"] == 409
    )
    return result


def main() -> dict:
    with experiment("canary") as (data, out, env):
        report: dict = {"environment": env, "previous_revision": previous_image()}
        try:
            report["canary"] = canary(data)
            report["flags"] = flags(data)
        finally:
            flag_file("on")
            compose("stop", "app-canary", profiles=PROFILES)
            nginx(0)
            recreate_apps("dev")
            compose("up", "-d", "--no-deps", "flags", profiles=PROFILES)
        report["passed"] = report["canary"]["passed"] and report["flags"]["passed"]
        write_json(out / "summary.json", report)
        return report


if __name__ == "__main__":
    import json

    print(json.dumps(main(), indent=2, ensure_ascii=False))
