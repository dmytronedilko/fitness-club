"""О6.1: the boundary of the rollback and the state of the data.

The new version is running with the CONTRACT step (015) applied and the flag on. We ask three questions with the real
previous version (`fitclub:v0.4`):
  1. Can the previous version work after 015?  Yes: its INSERT does not write `seats`, and the DEFAULT 1 of 015
     fills it, so the schema is not what stops a rollback; the data is (see 2).
  2. After the step back 015 -> EXPAND (constraints removed, no data touched), does it work? Yes, with one trap: a
     paired enrollment (2 seats) is read by the previous version as one seat, so cancelling it frees ONE seat and the
     counter of the class drifts. We measure the drift.
  3. The documented procedure before a rollback: flag off, paired enrollments are cancelled by the NEW version, then the
     step back and the previous version. The counters stay exact.
Everything is put back on the new version with 015 applied at the end.
"""

import time
import uuid

import httpx
from common import (
    APP_B,
    Data6,
    auth,
    compose,
    contract,
    expand_only,
    experiment,
    flag_file,
    previous_image,
    psql,
    recreate_apps,
    schema_state,
    write_json,
)  # fmt: skip


def post(base: str, user: str, path: str, **body) -> httpx.Response:
    return httpx.post(
        base + path, json=body or None, headers={**auth(user), "Idempotency-Key": str(uuid.uuid4())}, timeout=10
    )


def counters(data: Data6, class_id: str) -> dict:
    enrolled, offered, expected = data.db.execute(
        "SELECT enrolled, offered, (SELECT coalesce(sum(coalesce(seats, 1)), 0) FROM enrollment "
        "WHERE class_id = %(c)s AND status = 'enrolled') FROM gym_class WHERE id = %(c)s",
        {"c": class_id},
    ).fetchone()
    return {
        "counter_enrolled": enrolled,
        "seats_of_enrolled_rows": int(expected),
        "consistent": enrolled == int(expected),
    }


def scene(data: Data6) -> tuple[str, str, str]:
    """A class with one paired enrollment (2 seats) and one single (1 seat); returns the class and both owners."""
    class_id = data.gym_class(10)
    pair_owner, partner, single = data.users(3)
    assert post(APP_B, pair_owner, "/v1/enrollments", class_id=class_id, partner_user_id=partner).status_code == 201
    assert post(APP_B, single, "/v1/enrollments", class_id=class_id).status_code == 201
    return class_id, pair_owner, single


def cancel(base: str, user: str, class_id: str, data: Data6) -> httpx.Response:
    row = data.db.execute(
        "SELECT id FROM enrollment WHERE user_id = %s AND class_id = %s AND status = 'enrolled'", (user, class_id)
    ).fetchone()
    return httpx.post(f"{base}/v1/enrollments/{row[0]}/cancel", headers=auth(user), timeout=10)


def main() -> dict:
    with experiment("rollback") as (data, out, env):
        report: dict = {"environment": env, "previous_revision": previous_image()}
        try:
            flag_file("on")
            time.sleep(4)
            report["schema_at_start"] = schema_state()

            # 1. the previous version after 015
            recreate_apps("v0.4", ("app-b",))
            probe = data.users(1)[0]
            blocked = post(APP_B, probe, "/v1/enrollments", class_id=data.gym_class(5))
            report["previous_after_contract"] = {
                "enroll_status": blocked.status_code,
                "works": blocked.status_code == 201,
                "seats_written_by_default": psql(
                    f"SELECT seats FROM enrollment WHERE id = '{blocked.json().get('id', '')}'"
                ),
                "reason": "the INSERT of the previous version does not name `seats`: DEFAULT 1 of 015 fills it",
            }

            # 2. one step back, the previous version, a paired enrollment cancelled by it
            recreate_apps("dev", ("app-b",))
            class_id, pair_owner, single = scene(data)
            report["before_rollback_without_procedure"] = counters(data, class_id)
            expand_only()
            report["schema_after_step_back"] = schema_state()
            recreate_apps("v0.4", ("app-b",))
            worked = post(APP_B, probe, "/v1/enrollments", class_id=data.gym_class(5))
            cancelled = cancel(APP_B, pair_owner, class_id, data)
            report["previous_after_step_back"] = {
                "enroll_status": worked.status_code,
                "cancel_paired_status": cancelled.status_code,
                "class_after_cancelling_the_pair": counters(data, class_id),
            }

            # 3. the procedure: flag off, the new version cancels paired enrollments, step back, previous version
            contract()
            recreate_apps("dev", ("app-b",))
            class_2, pair_2, single_2 = scene(data)
            flag_file("off")
            time.sleep(4)
            refused = post(APP_B, data.users(1)[0], "/v1/enrollments", class_id=class_2, partner_user_id=pair_2)
            cancel(APP_B, pair_2, class_2, data)  # the new version frees both seats
            report["procedure"] = {
                "new_paired_requests_with_flag_off": refused.status_code,
                "paired_rows_left": int(
                    psql(
                        f"SELECT count(*) FROM enrollment WHERE class_id = '{class_2}' AND seats = 2 AND status = 'enrolled'"  # noqa: E501
                    )
                ),
                "class_before_step_back": counters(data, class_2),
            }
            expand_only()
            recreate_apps("v0.4", ("app-b",))
            cancel(APP_B, single_2, class_2, data)
            report["procedure"]["class_after_previous_version_worked"] = counters(data, class_2)
        finally:
            flag_file("on")
            recreate_apps("dev")
            contract()
            compose("exec", "-T", "nginx", "nginx", "-s", "reload")
        report["schema_at_end"] = schema_state()
        drift = report["previous_after_step_back"]["class_after_cancelling_the_pair"]
        report["passed"] = (
            report["previous_after_contract"]["works"]
            and report["previous_after_contract"]["seats_written_by_default"] == "1"
            and report["previous_after_step_back"]["enroll_status"] == 201
            and not drift["consistent"]
            and report["procedure"]["class_after_previous_version_worked"]["consistent"]
            and report["schema_at_end"]["seats_nullable"] == "NO"
        )
        write_json(out / "summary.json", report)
        return report


if __name__ == "__main__":
    import json

    print(json.dumps(main(), indent=2, ensure_ascii=False))
