"""О6.1, О6.4, Д6.3: the whole update in order - expand, backfill, rolling update under load, contract, flag.

State at the start: the database is brought back to the EXPAND step (015 reverted, the previous version of the server
`fitclub:v0.4` runs in app-a and app-b, the flag `paired-enrollment` is off). Then:
  1. a steady load through nginx (8 users, ~8 units/s, every unit = list + enroll + cancel) runs;
  2. tools/rolling-update.sh replaces app-a and then app-b with the new version, one by one, waiting for /ready;
  3. the load stops, we count: requests, duration, technical errors (the limit is 0.5 %) and expected rejections;
  4. the rows written without `seats` while the previous version ran are counted, the batched backfill and the
     CONTRACT migration 015 are applied; 015 must refuse while NULLs remain (checked first);
  5. the flag is switched on in the file: the time until a paired request is accepted by a running instance is measured.
"""

import time

import httpx
from common import (
    REPO,
    WEB,
    Data6,
    Load,
    auth,
    contract,
    expand_only,
    experiment,
    flag_file,
    null_seats,
    previous_image,
    psql,
    recreate_apps,
    schema_state,
    sh,
    wait_ready,
    write_csv,
    write_json,
)  # fmt: skip

PAIR = {"class_id": None, "partner_user_id": None}


def paired_status(data: Data6, user: str, partner: str) -> int:
    class_id = data.gym_class(10)
    headers = {**auth(user), "Idempotency-Key": time.strftime("%H%M%S") + str(time.monotonic())}
    return httpx.post(
        f"{WEB}/v1/enrollments", json={"class_id": class_id, "partner_user_id": partner}, headers=headers, timeout=10
    ).status_code


def main() -> dict:
    with experiment("rollout") as (data, out, env):
        report: dict = {"environment": env, "previous_revision": previous_image()}
        try:
            flag_file("off")
            time.sleep(4)
            expand_only()
            report["schema_at_start"] = schema_state()
            recreate_apps("v0.4")
            user, partner = data.users(2)

            load = Load(data)
            load.start()
            time.sleep(8)  # the old version alone: the baseline
            baseline = len(load.records)
            started = time.monotonic()
            output = sh("sh", "tools/rolling-update.sh", "app-a", "app-b", env={"APP_TAG": "dev"})
            report["rolling_update_s"] = round(time.monotonic() - started, 1)
            report["rolling_update_log"] = [
                line for line in output.splitlines() if line.startswith(("replacing", "  app", "done"))
            ]
            time.sleep(6)  # the new version alone
            report["load"] = load.finish()
            report["requests_before_update"] = baseline
            write_csv(out / "timeline.csv", load.timeline())

            report["schema_after_update"] = schema_state()
            report["paired_with_flag_off_status"] = paired_status(data, user, partner)

            # 015 refuses while some row has no seats (the previous version wrote them): run its SQL as it is
            null_before = null_seats()
            try:
                psql((REPO / "migrations" / "015_web_paired_contract.sql").read_text(encoding="utf-8"))
                report["contract_refused_with_nulls"] = False
            except RuntimeError as error:
                report["contract_refused_with_nulls"] = "contract refused" in str(error)
            started = time.monotonic()
            migrate_output = contract()
            report["backfill"] = {
                "rows_without_seats_before": null_before,
                "seconds": round(time.monotonic() - started, 1),
                "migrate_output": [
                    line for line in migrate_output.splitlines() if "backfill" in line or "applied" in line
                ],
                "rows_without_seats_after": null_seats(),
            }
            report["schema_after_contract"] = schema_state()

            wait_ready(WEB)
            flag_file("on")
            changed = time.monotonic()
            user2, partner2 = data.users(2)
            status = 0
            while time.monotonic() - changed < 30 and status != 201:
                status = paired_status(data, user2, partner2)
                if status != 201:
                    time.sleep(0.25)
            report["flag_on_after_s"] = round(time.monotonic() - changed, 2)
            report["paired_with_flag_on_status"] = status
        finally:
            flag_file("on")
            recreate_apps("dev")
            if null_seats() or schema_state()["seats_nullable"] == "YES":
                contract()
        report["passed"] = (
            report["load"]["technical_error_share_percent"] <= 0.5
            and report["backfill"]["rows_without_seats_before"] > 0
            and report["contract_refused_with_nulls"]
            and report["backfill"]["rows_without_seats_after"] == 0
            and report["schema_after_contract"]["seats_nullable"] == "NO"
            and report["paired_with_flag_off_status"] == 409
            and report["paired_with_flag_on_status"] == 201
        )
        write_json(out / "summary.json", report)
        return report


if __name__ == "__main__":
    import json

    print(json.dumps(main(), indent=2, ensure_ascii=False))
