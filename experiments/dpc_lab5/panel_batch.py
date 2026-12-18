"""O5.5: GET /v1/panel/batch gives the same windows as the stream when all events are within the allowed lateness.

    uv run --project backend python experiments/dpc_lab5/panel_batch.py

Both read the same events with the same rules: windows [start, end) of 15 minutes by event time, the same
deduplication by event_id, in / out counters, only finalized windows (watermark = the largest event time - delay).
  mixed  : late passes up to 3 minutes, repeats, boundary events, delay 5 minutes - everything is within the
           allowed lateness: the panels must be equal by keys (club_id, window_start) and values;
  late   : passes up to 10 minutes late, delay 1 minute - the stream drops what the batch counts: the difference
           is visible and equals the events the stream dropped.
"""

import common as c

CASES = [("pb_mixed", "mixed", 5), ("pb_late", "late", 1)]
BATCH = 50


def main() -> int:
    results = []
    with c.experiment("panel-batch") as (out, env):
        started = []
        for name, scenario, delay in CASES:
            events = c.generate(scenario)
            topic = c.topic(f"lab5-{name.replace('_', '-')}")
            c.send(topic, events)
            c.clean(name)
            job = c.start_stream(name, topic, watermark_minutes=delay, max_offsets_per_trigger=BATCH, idle_exit_s=20)
            started.append((name, scenario, delay, topic, events, job))
        for name, scenario, delay, topic, events, job in started:
            code = job.wait()
            stream = c.stream_panel(name)
            batch = c.batch_panel(topic, watermark_minutes=delay)
            cmp = c.compare_windows(stream, batch["windows"])
            distinct = len(c.distinct_events(events))
            result = {
                "scenario": scenario, "delay_min": delay, "distinct_events": distinct,
                "windows_stream": cmp["windows_left"], "windows_batch": cmp["windows_right"],
                "different_windows": cmp["different"], "only_stream": cmp["only_left"],
                "only_batch": cmp["only_right"], "equal": cmp["equal"], "counted_stream": cmp["total_left"],
                "counted_batch": cmp["total_right"], "dropped_by_stream": cmp["total_right"] - cmp["total_left"],
                "exit_code": code, "batch_watermark": batch["watermark"],
            }  # fmt: skip
            results.append(result)
            print(result, flush=True)
        c.write_csv(out / "panels.csv", results)
        mixed, late = results
        passed = (
            mixed["equal"]
            and not late["equal"]
            and late["dropped_by_stream"] > 0
            and all(r["exit_code"] == 0 for r in results)
        )
        c.write_json(
            out / "summary.json",
            {"experiment": "dpc-lab5/panel-batch", "environment": env, "runs": results, "passed": passed},
        )
        return 0 if passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
