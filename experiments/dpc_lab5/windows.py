"""O5.2: 15-minute windows by event time, counters in / out per club, only FINALIZED windows in the panel.

    uv run --project backend python experiments/dpc_lab5/windows.py

The control set of the course kit (6 passes of two gates on the edges of two windows and one tick) with the
watermark delay of 5 minutes:
  1. send the 6 events WITHOUT the tick: the watermark is 08:29:59.999 - 5 min = 08:24:59.999, so only the windows
     that end at 08:15 are finalized; the panel shows 2 windows, not 4 (the open windows are not shown);
  2. send the tick (event time 09:00): the watermark becomes 08:55, the other two windows are finalized;
     the panel equals the expected 4 windows of the kit exactly (the pass at 08:14:59.999 is in the first window,
     the pass at 08:15:00.000 in the second: the end of a window belongs to the next one);
  3. the same events in a SHUFFLED order (watermark delay of 30 min so that nothing is late): the same windows,
     because the windows follow the event time, not the order of arrival.
"""

import json
import random
import time
from pathlib import Path

import common as c

EVENTS = c.REPO / "analytics/gen/control.jsonl"
EXPECTED = json.loads((c.REPO / "analytics/gen/control-expected.json").read_text(encoding="utf-8"))
TICK = {
    "event_id": "tick-control", "event_time": "2026-10-12T09:00:00.000Z", "member_id": "tick", "club_id": "tick",
    "direction": "tick",
}  # fmt: skip


def write(name: str, events: list[dict]) -> Path:
    c.INPUTS.mkdir(parents=True, exist_ok=True)
    path = c.INPUTS / f"{name}.jsonl"
    path.write_text("".join(json.dumps(e) + "\n" for e in events), encoding="utf-8")
    return path


def processed(name: str, events: int) -> bool:
    return sum(p["input_rows"] for p in c.progress(name)) >= events


def view(windows: list[dict]) -> list[dict]:
    return [{k: w[k] for k in ("club_id", "window_start", "window_end", "in", "out")} for w in windows]


def main() -> int:
    every = [json.loads(line) for line in EVENTS.read_text(encoding="utf-8").splitlines() if line.strip()]
    events = [e for e in every if e["direction"] in ("in", "out")]  # the file of the kit ends with the tick
    assert len(events) == 6 and every[-1]["direction"] == "tick"
    steps = []
    with c.experiment("windows") as (out, env):
        # 1 + 2: the panel before and after the tick
        name = "windows_a"
        c.clean(name)
        topic = c.topic("lab5-windows-a")
        job = c.start_stream(name, topic, watermark_minutes=5)
        try:
            c.send(topic, write("control-6", events))
            c.wait_for(lambda: processed(name, 6), 180, "the 6 events were not read")
            time.sleep(8)  # a no-data micro-batch may still follow; the panel must not change
            before = view(c.stream_panel(name))
            c.send(topic, write("control-tick", [TICK]))
            c.wait_for(lambda: len(c.stream_panel(name)) >= 4, 120, "the windows were not finalized by the tick")
            time.sleep(4)
            after = view(c.stream_panel(name))
            db_rows = c.table_rows(name)
        finally:
            job.kill()
        steps.append({
            "step": "6 events, then the tick", "panel_before_tick": len(before),
            "windows_before_tick": [f"{w['club_id']} {w['window_start'][11:16]} in={w['in']} out={w['out']}" for w in before],  # noqa: E501
            "panel_after_tick": len(after), "equals_expected_after_tick": c.compare_windows(after, EXPECTED)["equal"],
            "only_first_two_before": {w["window_start"] for w in before} == {"2026-10-12T08:00:00.000Z"},
            "rows_in_database": len(db_rows),
        })  # fmt: skip
        print(steps[-1], flush=True)

        # 3: shuffled arrival order
        name = "windows_b"
        c.clean(name)
        topic = c.topic("lab5-windows-b")
        shuffled = list(events)
        random.Random(5).shuffle(shuffled)
        c.send(topic, write("control-shuffled", [*shuffled, TICK]))
        run = c.run_stream(name, topic, watermark_minutes=30)
        shuffled_panel = view(c.stream_panel(name))
        steps.append({
            "step": "shuffled order, delay 30 min", "order": [e["event_id"] for e in shuffled],
            "panel": len(shuffled_panel), "equals_expected": c.compare_windows(shuffled_panel, EXPECTED)["equal"],
            "exit_code": run["exit_code"],
        })  # fmt: skip
        print(steps[-1], flush=True)

        c.write_json(out / "windows.json", {"expected": EXPECTED, "after_tick": after, "before_tick": before})
        passed = (
            steps[0]["panel_before_tick"] == 2 and steps[0]["only_first_two_before"]
            and steps[0]["equals_expected_after_tick"] and steps[1]["equals_expected"]
        )  # fmt: skip
        c.write_json(
            out / "summary.json",
            {"experiment": "dpc-lab5/windows", "environment": env, "steps": steps, "passed": passed},
        )
        return 0 if passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
