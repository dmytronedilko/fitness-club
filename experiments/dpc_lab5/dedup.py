"""O5.1: duplicates of events do not change the result; the state of the deduplication stays bounded.

    uv run --project backend python experiments/dpc_lab5/dedup.py

An event is {event_id, member_id, club_id, direction, event_time}: `event_id` is stable (a repeat of a delivery
keeps it), `event_time` is the moment of the pass (the generator draws it, the turnstile would put it).
Three runs over topics with ONE partition and micro-batches of 100 events:
  A  scenario normal      (2400 events, no repeats), dedup on     - the reference of the stream
  B  scenario duplicates  (the same events + ~15 % repeated deliveries), dedup on
  C  scenario duplicates, dedup off                              - what the repeats do to the counters
The state of the deduplication is bounded by the watermark: its rows are read from the progress of every
micro-batch and compared with the number of distinct events.
"""

import common as c

RUNS = [("a", "normal", "on"), ("b", "duplicates", "on"), ("c", "duplicates", "off")]


def main() -> int:
    results, progress_rows = [], []
    with c.experiment("dedup") as (out, env):
        reference = None
        for letter, scenario, dedup in RUNS:
            name = f"dedup_{letter}"
            c.clean(name)
            events = c.generate(scenario)
            topic = c.topic(f"lab5-{name}".replace("_", "-"))
            c.send(topic, events)
            run = c.run_stream(name, topic, dedup=dedup, max_offsets_per_trigger=100)
            rows = c.table_rows(name)
            distinct = c.distinct_events(events)
            if reference is None:
                reference = rows
            lines = len(c.read_events(events))
            operators = [p.get("operators", {}) for p in run["progress"]]
            dedup_rows = [v for ops in operators for k, v in ops.items() if "dedup" in k.lower()]
            result = {
                "run": letter, "scenario": scenario, "dedup": dedup, "lines_sent": lines,
                "distinct_events": len(distinct), "repeated_deliveries": lines - len(distinct) - 1,
                "counted_in_out": sum(r["in"] + r["out"] for r in rows), "windows": len(rows),
                "equal_to_reference": c.compare_windows(rows, reference)["equal"],
                "micro_batches": len(run["progress"]), "peak_dedup_state_rows": max(dedup_rows, default=None),
                "peak_state_rows_all": max((p["state_rows"] for p in run["progress"]), default=None),
                "exit_code": run["exit_code"], "seconds": run["seconds"],
            }  # fmt: skip
            results.append(result)
            progress_rows += [
                {"run": letter, **{k: v for k, v in p.items() if k != "operators"}} for p in run["progress"]
            ]
            print(result, flush=True)
        c.write_csv(out / "runs.csv", results)
        c.write_csv(out / "progress.csv", progress_rows)
        a, b, cc = results
        passed = (
            a["equal_to_reference"] and b["equal_to_reference"] and not cc["equal_to_reference"]
            and b["counted_in_out"] == b["distinct_events"] and cc["counted_in_out"] > cc["distinct_events"]
            and b["repeated_deliveries"] > 0
        )  # fmt: skip
        c.write_json(
            out / "summary.json",
            {"experiment": "dpc-lab5/dedup", "environment": env, "runs": results, "passed": passed},
        )
        return 0 if passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
