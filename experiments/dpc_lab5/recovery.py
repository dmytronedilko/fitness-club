"""O5.4: the job is killed and restarted from the SAME checkpoint; the result equals the run without a failure.

    uv run --project backend python experiments/dpc_lab5/recovery.py

Events: scenario `mixed` (late passes, repeats, boundary events; 2638 lines), one partition, micro-batches of 100.
  A  no failure                                   - the reference
  B  the job dies right after the sink wrote micro-batch N (before the checkpoint commit), upsert sink,
     restarted with the same checkpoint           - batch N is delivered AGAIN
  C  the same crash with a naive sink (plain INSERT, no key) - what a replayed batch does without idempotence
  D  `kill -9` of the driver in the middle of the stream (a real crash at a random moment), upsert sink, restart
     with the same checkpoint, the rest of the events is sent after the crash
N is the first micro-batch of the run A that finalized windows. The check is by keys: no window missing, no window
twice, in and out equal to the run A. The log table panel_batch_log shows the redelivery (attempts = 2).
"""

import common as c

BATCH = 100


def fresh(name: str, topic: str, file, **options):
    c.clean(name)
    return c.run_stream(name, topic, max_offsets_per_trigger=BATCH, **options)


def main() -> int:
    runs = []
    with c.experiment("recovery") as (out, env):
        mixed = c.generate("mixed")
        topic = c.topic("lab5-recovery")
        c.send(topic, mixed)

        fresh("rec_a", topic, mixed)
        reference = c.table_rows("rec_a")
        first_batch = next(r["batch_id"] for r in c.log_rows("rec_a") if r["window_rows"] > 0)
        runs.append({"run": "A no failure", "exit_code": 0, "crash_batch": None, "rows": len(reference),
                     "duplicated_keys": 0, "equal_to_a": True,
                     "max_attempts": max(r["attempts"] for r in c.log_rows("rec_a"))})  # fmt: skip
        print(runs[-1], "first batch with windows:", first_batch, flush=True)

        for letter, sink in (("b", "upsert"), ("c", "naive")):
            name = f"rec_{letter}"
            c.clean(name)
            crash = c.run_stream(name, topic, max_offsets_per_trigger=BATCH, sink=sink, crash_after_write=first_batch)
            after_crash = c.table_rows(name)
            checkpoint = c.compose("ls", f"/data/checkpoints/lab5-{name}", check=False).split()
            restart = c.run_stream(name, topic, max_offsets_per_trigger=BATCH, sink=sink)
            rows = c.table_rows(name)
            log = {r["batch_id"]: r["attempts"] for r in c.log_rows(name)}
            cmp = c.compare_windows(rows, reference)
            runs.append({
                "run": f"{letter.upper()} crash after batch {first_batch}, {sink} sink",
                "exit_code": crash["exit_code"],
                "crash_batch": first_batch, "rows_after_crash": len(after_crash), "rows": len(rows),
                "duplicated_keys": cmp["duplicated_keys"], "equal_to_a": cmp["equal"],
                "total_counted": cmp["total_left"], "total_reference": cmp["total_right"],
                "attempts_of_crash_batch": log.get(first_batch), "max_attempts": max(log.values()),
                "restart_exit_code": restart["exit_code"], "checkpoint_dirs": checkpoint,
            })  # fmt: skip
            print(runs[-1], flush=True)

        # D: kill -9 in the middle of the stream
        name = "rec_d"
        c.clean(name)
        lines = mixed.read_text(encoding="utf-8").splitlines(keepends=True)
        part1, part2 = c.INPUTS / "mixed-part1.jsonl", c.INPUTS / "mixed-part2.jsonl"
        part1.write_text("".join(lines[:1500]), encoding="utf-8")
        part2.write_text("".join(lines[1500:]), encoding="utf-8")
        topic_d = c.topic("lab5-recovery-d")
        c.send(topic_d, part1)
        job = c.start_stream(name, topic_d, max_offsets_per_trigger=BATCH)
        c.wait_for(lambda: sum(p["input_rows"] for p in c.progress(name)) >= 700, 240, "the job did not start")
        killed_after = sum(p["input_rows"] for p in c.progress(name))
        job.kill()
        batches_before = len(c.log_rows(name))
        c.send(topic_d, part2)
        restart = c.run_stream(name, topic_d, max_offsets_per_trigger=BATCH)
        rows = c.table_rows(name)
        cmp = c.compare_windows(rows, reference)
        runs.append({
            "run": "D kill -9 of the driver, restart, upsert sink", "exit_code": job.process.returncode,
            "crash_batch": None, "rows": len(rows), "duplicated_keys": cmp["duplicated_keys"],
            "equal_to_a": cmp["equal"],
            "events_read_before_kill": killed_after, "batches_logged_before_kill": batches_before,
            "max_attempts": max(r["attempts"] for r in c.log_rows(name)), "restart_exit_code": restart["exit_code"],
        })  # fmt: skip
        print(runs[-1], flush=True)

        columns = [k for k in dict.fromkeys(k for r in runs for k in r) if k != "checkpoint_dirs"]
        c.write_csv(out / "runs.csv", [{k: r.get(k, "") for k in columns} for r in runs])
        b, naive, d = runs[1], runs[2], runs[3]
        passed = (
            b["equal_to_a"] and b["attempts_of_crash_batch"] == 2 and b["duplicated_keys"] == 0
            and naive["duplicated_keys"] > 0 and not naive["equal_to_a"] and d["equal_to_a"]
            and b["restart_exit_code"] == 0 and d["restart_exit_code"] == 0
        )  # fmt: skip
        c.write_json(out / "summary.json", {
            "experiment": "dpc-lab5/recovery", "environment": env, "micro_batch_events": BATCH,
            "first_batch_with_windows": first_batch, "runs": runs, "passed": passed,
        })  # fmt: skip
        return 0 if passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
