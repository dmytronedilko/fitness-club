"""D5.2: dwell time of a visit with an own state per member and a session timeout (analytics/jobs/dwell.py).

    uv run --project backend python experiments/dpc_lab5/sessions.py

A handcrafted sequence (one club, event time 2026-11-03), watermark delay 5 minutes, session timeout 180 minutes:
  m1  in 08:00, out 08:50, in 10:00, out 10:20     two sessions: 3000 s and 1200 s
  m2  in 08:10, no out                              closed by the TIMEOUT (08:10 + 180 min = 11:10)
  m3  in 08:20, out 09:05                           2700 s
  m4  in 08:30, in 08:31 (repeated), out 09:00      one session from 08:30: 1800 s
  m5  out 08:40 without in                          no session
  m6  in 08:45, its `out` 08:55 arrives after an event of 08:57 (late, within the delay)   600 s
The job runs until the first tick (event time 09:30): then m2 is NOT closed yet (11:10 is far from the clock);
after the second tick (12:00) the watermark is 11:55 and the timeout of m2 fires. The sessions of the table are
compared with the expectation computed here, by keys.
"""

import json
import time
from datetime import datetime, timedelta

import common as c

DAY = datetime.fromisoformat("2026-11-03T00:00:00+00:00")
CLUB = "club-center"


def at(hhmm: str) -> str:
    hour, minute = map(int, hhmm.split(":"))
    return (DAY + timedelta(hours=hour, minutes=minute)).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def event(number: int, member: str, direction: str, hhmm: str) -> dict:
    return {"event_id": f"s{number:03d}", "member_id": member, "club_id": CLUB, "direction": direction,
            "event_time": at(hhmm)}  # fmt: skip


SEQUENCE = [
    event(1, "m1", "in", "08:00"), event(2, "m2", "in", "08:10"), event(3, "m3", "in", "08:20"),
    event(4, "m4", "in", "08:30"), event(5, "m4", "in", "08:31"), event(6, "m5", "out", "08:40"),
    event(7, "m6", "in", "08:45"), event(8, "m1", "out", "08:50"), event(9, "m4", "out", "09:00"),
    event(10, "m6", "in", "08:57"), event(11, "m6", "out", "08:55"), event(12, "m3", "out", "09:05"),
    event(13, "m1", "in", "10:00"), event(14, "m1", "out", "10:20"),
]  # fmt: skip
TICK1 = {"event_id": "tick-1", "member_id": "tick", "club_id": "tick", "direction": "tick", "event_time": at("09:30")}
TICK2 = {"event_id": "tick-2", "member_id": "tick", "club_id": "tick", "direction": "tick", "event_time": at("12:00")}
EXPECTED = {
    ("m1", at("08:00")): (3000, "out"), ("m1", at("10:00")): (1200, "out"), ("m2", at("08:10")): (None, "timeout"),
    ("m3", at("08:20")): (2700, "out"), ("m4", at("08:30")): (1800, "out"), ("m6", at("08:45")): (600, "out"),
}  # fmt: skip


def sessions(name: str) -> dict:
    with c.connect() as conn:
        exists = conn.execute("SELECT to_regclass(%s) AS t", (f"dwell_x_{name}",)).fetchone()["t"]
        if not exists:
            return {}
        rows = conn.execute(
            f"""SELECT member_id, to_char(entered AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.MS"Z"') AS entered,
                       seconds, closed_by FROM dwell_x_{name}"""
        ).fetchall()
    return {(r["member_id"], r["entered"]): (r["seconds"], r["closed_by"]) for r in rows}


def write(name: str, events: list) -> object:
    c.INPUTS.mkdir(parents=True, exist_ok=True)
    path = c.INPUTS / f"{name}.jsonl"
    path.write_text("".join(json.dumps(e) + "\n" for e in events), encoding="utf-8")
    return path


def main() -> int:
    with c.experiment("sessions") as (out, env):
        name = "sessions"
        with c.connect() as conn:
            conn.execute(f"DROP TABLE IF EXISTS dwell_x_{name}")
            conn.execute("DELETE FROM panel_batch_log WHERE query_name = %s", (name,))
        c.compose("rm", "-rf", f"/data/checkpoints/lab5-{name}", check=False)
        topic = c.topic("lab5-sessions")
        job = c.start_dwell(name, topic, watermark_minutes=5, session_timeout_minutes=180)
        try:
            c.send(topic, write("sessions-1", SEQUENCE))
            c.send(topic, write("sessions-tick1", [TICK1]))
            c.wait_for(lambda: len(sessions(name)) >= 5, 240, "the sessions were not closed by out events")
            time.sleep(10)
            after_tick1 = sessions(name)
            c.send(topic, write("sessions-tick2", [TICK2]))
            c.wait_for(lambda: len(sessions(name)) >= 6, 120, "the timeout of m2 did not fire")
            time.sleep(4)
            after_tick2 = sessions(name)
        finally:
            job.kill()

        def show(d: dict) -> list[dict]:
            return [
                {"member": k[0], "entered": k[1][11:16], "seconds": v[0], "closed_by": v[1]}
                for k, v in sorted(d.items())
            ]

        result = {
            "after_first_tick": show(after_tick1), "after_second_tick": show(after_tick2),
            "expected": show(EXPECTED), "equal_to_expected": after_tick2 == EXPECTED,
            "m2_open_after_first_tick": ("m2", at("08:10")) not in after_tick1,
            "sessions_after_first_tick": len(after_tick1), "sessions_after_second_tick": len(after_tick2),
        }  # fmt: skip
        print(json.dumps(result, indent=1))
        c.write_csv(out / "sessions.csv", [{"stage": "second tick", **r} for r in result["after_second_tick"]])
        passed = result["equal_to_expected"] and result["m2_open_after_first_tick"] and len(after_tick1) == 5
        c.write_json(
            out / "summary.json", {"experiment": "dpc-lab5/sessions", "environment": env, **result, "passed": passed}
        )
        return 0 if passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
