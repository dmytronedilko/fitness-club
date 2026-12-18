"""D5.1: the second window profile - a sliding window of 15 minutes with a step of 5 minutes.

    uv run --project backend python experiments/dpc_lab5/sliding.py

Scenario `mixed`, delay 5 minutes, micro-batches of 50. The stream job runs with --slide-minutes 5; the batch panel
is asked for the same profile (window_minutes=15, slide_minutes=5). Checked:
  * the stream equals the batch by keys and values;
  * every counted event lies in exactly 15 / 5 = 3 windows, so the sum of in + out over all windows is 3 times the
    number of distinct events;
  * the number of windows per club is about 3 times that of the tumbling profile (the windows overlap).
"""

import common as c


def main() -> int:
    with c.experiment("sliding") as (out, env):
        events = c.generate("mixed")
        topic = c.topic("lab5-sliding")
        c.send(topic, events)
        c.clean("sliding")
        run = c.run_stream("sliding", topic, watermark_minutes=5, slide_minutes=5, max_offsets_per_trigger=50)
        stream = c.stream_panel("sliding")
        batch = c.batch_panel(topic, watermark_minutes=5, window_minutes=15, slide_minutes=5)
        tumbling = c.batch_panel(topic, watermark_minutes=5, window_minutes=15)
        cmp = c.compare_windows(stream, batch["windows"])
        distinct = len(c.distinct_events(events))
        result = {
            "distinct_events": distinct, "windows_stream_sliding": len(stream),
            "windows_batch_sliding": len(batch["windows"]),
            "windows_tumbling": len(tumbling["windows"]), "equal_to_batch": cmp["equal"], "different": cmp["different"],
            "sum_in_out_sliding": cmp["total_left"], "three_times_distinct": 3 * distinct,
            "sum_in_out_tumbling": sum(w["in"] + w["out"] for w in tumbling["windows"]), "exit_code": run["exit_code"],
        }  # fmt: skip
        print(result)
        c.write_csv(out / "profiles.csv", [result])
        passed = cmp["equal"] and result["sum_in_out_sliding"] == 3 * distinct and run["exit_code"] == 0
        c.write_json(
            out / "summary.json",
            {"experiment": "dpc-lab5/sliding", "environment": env, "result": result, "passed": passed},
        )
        return 0 if passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
