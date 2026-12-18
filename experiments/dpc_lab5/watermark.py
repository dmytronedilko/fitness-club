"""O5.3: two watermark delays over the same controlled sequence (late.jsonl, one partition).

    uv run --project backend python experiments/dpc_lab5/watermark.py

The file has 2400 distinct events; 20 % of them arrive 1-10 minutes after their time. The order of the file is
the order of arrival, the topic has ONE partition and a micro-batch reads exactly 50 events, so both runs see the
same sequence in the same batches. Delays: 1 and 8 minutes (side by side), then 1 minute with the deduplication off.
Measured for every delay:
  * counted events (the sum of in + out in the finalized windows) and dropped = distinct - counted;
  * `dropped_by_watermark` that Spark reports in the progress of the micro-batches;
  * the latency of a window in EVENT time: the largest event time that the job had read when it wrote the window,
    minus the end of the window;
  * a replay of the rule outside Spark, compared with the measured number of dropped events. The watermark of a batch
    is the largest event time of the batches before it minus the delay; the test "late" uses the watermark one
    batch OLDER than that. With the deduplication on, an event is dropped when its event time is below that older
    watermark; with it off, when the window of the event has ended before it (the aggregation alone).
Events that are behind the watermark of their own batch but still counted are counted separately.
"""

import statistics
from datetime import datetime, timedelta
from typing import Any

import common as c

BATCH = 50
RUNS = ((1, "on"), (8, "on"), (1, "off"))  # (delay in minutes, deduplication)


def when(text: str) -> datetime:
    return datetime.fromisoformat(text.replace("Z", "+00:00"))


def is_late(moment: datetime, watermark: datetime, rule: str) -> bool:
    """rule "event": the event time is below the watermark (the deduplication drops by this);
    rule "window": the window of the event has ended before the watermark (the aggregation alone drops by this)."""
    if rule == "event":
        return moment < watermark
    start = datetime.fromtimestamp(moment.timestamp() // 900 * 900, tz=moment.tzinfo)
    return start + timedelta(minutes=15) <= watermark


def replay(events: list[dict[str, Any]], delay: int, rule: str) -> dict[str, Any]:
    """The rule replayed outside Spark.

    The watermark that a micro-batch has at its start is the largest event time of the batches before it minus the
    delay. The check "is this event late" uses the watermark of the PREVIOUS batch (one batch older): an event is
    dropped when it is late against that older value. `behind_current_but_counted` are the events that are late
    against the watermark the batch has at its start and are still counted for this reason.
    """
    history: list[datetime] = []  # the watermark that the next batch has at its start, one per batch
    newest: datetime | None = None
    dropped = behind_current = 0
    newest_by_batch: list[datetime] = []
    for first in range(0, len(events), BATCH):
        batch = events[first : first + BATCH]
        current = history[-1] if history else None
        older = history[-2] if len(history) >= 2 else None
        for event in batch:
            if event["direction"] not in ("in", "out"):
                continue
            moment = when(event["event_time"])
            if older is not None and is_late(moment, older, rule):
                dropped += 1
            elif current is not None and is_late(moment, current, rule):
                behind_current += 1
        newest = max([when(e["event_time"]) for e in batch] + ([newest] if newest else []))
        history.append(newest - timedelta(minutes=delay))
        newest_by_batch.append(newest)
    return {"dropped": dropped, "behind_current_but_counted": behind_current, "newest_by_batch": newest_by_batch}


def measure(name: str, delay: int, dedup: str, events: list, distinct: list, code: int) -> tuple[dict, list[dict]]:
    rows = c.table_rows(name)
    progress = c.progress(name)
    model = replay(events, delay, "event" if dedup == "on" else "window")
    latencies, per_window = [], []
    for row in rows:
        end = when(row["window_start"]) + timedelta(minutes=15)
        seen = model["newest_by_batch"][min(row["batch_id"], len(model["newest_by_batch"]) - 1)]
        latencies.append((seen - end).total_seconds() / 60)
        per_window.append({
            "run": name, "delay_min": delay, "club_id": row["club_id"], "window_start": row["window_start"],
            "written_in_batch": row["batch_id"], "latency_event_time_min": round(latencies[-1], 2),
        })  # fmt: skip
    counted = sum(r["in"] + r["out"] for r in rows)
    dropped = len(distinct) - counted
    result = {
        "run": name, "delay_min": delay, "dedup": dedup, "distinct_events": len(distinct), "counted": counted,
        "dropped": dropped, "dropped_share_pct": round(100 * dropped / len(distinct), 2),
        "spark_dropped_by_watermark": sum(p["dropped_by_watermark"] for p in progress),
        "replay_dropped": model["dropped"], "behind_current_watermark_but_counted": model["behind_current_but_counted"],
        "windows": len(rows), "latency_median_min": round(statistics.median(latencies), 2),
        "latency_max_min": round(max(latencies), 2), "micro_batches": len(progress), "exit_code": code,
    }  # fmt: skip
    return result, per_window


def main() -> int:
    results, latency_rows = [], []
    with c.experiment("watermark") as (out, env):
        late = c.generate("late", name="late")
        events = c.read_events(late)
        distinct = c.distinct_events(late)
        topic = c.topic("lab5-watermark")
        c.send(topic, late)
        started = []
        for delay, dedup in RUNS[:2]:  # the first two run side by side: 2 cores each
            name = f"wm_{delay}"
            c.clean(name)
            job = c.start_stream(
                name, topic, watermark_minutes=delay, dedup=dedup, max_offsets_per_trigger=BATCH, idle_exit_s=20
            )
            started.append((name, delay, dedup, job))
        for name, delay, dedup, job in started:
            code = job.wait()
            result, per_window = measure(name, delay, dedup, events, distinct, code)
            results.append(result)
            latency_rows += per_window
            print(result, flush=True)
        delay, dedup = RUNS[2]  # the same delay with the deduplication off: where do the drops of the counter go
        name = "wm_1_nodedup"
        c.clean(name)
        run = c.run_stream(
            name, topic, watermark_minutes=delay, dedup=dedup, max_offsets_per_trigger=BATCH, idle_exit_s=20
        )
        result, per_window = measure(name, delay, dedup, events, distinct, run["exit_code"])
        results.append(result)
        print(result, flush=True)
        c.write_csv(out / "delays.csv", results)
        c.write_csv(out / "latencies.csv", latency_rows)
        short, long, _ = results
        passed = (
            all(r["exit_code"] == 0 for r in results) and short["dropped"] > long["dropped"] >= 0
            and all(r["dropped"] == r["replay_dropped"] for r in results)
            and short["latency_median_min"] < long["latency_median_min"]
        )  # fmt: skip
        c.write_json(out / "summary.json", {
            "experiment": "dpc-lab5/watermark", "environment": env, "micro_batch_events": BATCH,
            "late_scenario": {"late_share": 0.2, "late_minutes": [1, 10]}, "runs": results, "passed": passed,
        })  # fmt: skip
        return 0 if passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
