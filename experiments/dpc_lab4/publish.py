"""D4.3: atomic publication of the report (a new folder + a pointer swapped by rename) against an in-place pointer.

    uv run --project backend python experiments/dpc_lab4/publish.py

A previous report is published. Four readers poll GET /v1/reports/main every few milliseconds while a new report is
computed and published. The job waits 1.5 s before the swap so that the readers are busy exactly then.
A response is TORN if it has no report although one was published before, or its rows are not exactly the rows of
one complete report (3000 rows, all of the old run or all of the new one), or the reader goes back from the new
run to the old one.
  atomic    : the pointer is written to a temp file and replaced by os.replace (rename)
  in-place  : the pointer is truncated and written in place (what a naive implementation does)
"""

import threading
import time

import common as c


def reader(stop: threading.Event, seen: list[dict], expected: int) -> None:
    with c.client() as http:
        while not stop.is_set():
            at = time.time()
            try:
                body = http.get("/v1/reports/main").json()
            except Exception as error:  # noqa: BLE001 - a failed read is an observation too
                seen.append({"at": at, "run": None, "rows": -1, "error": type(error).__name__})
                continue
            report = body.get("report")
            seen.append({"at": at, "run": report["run"] if report else None, "rows": len(body.get("rows", [])),
                         "error": None, "expected": expected})  # fmt: skip
            time.sleep(0.005)


def scenario(http, mode: str) -> dict:
    first = c.refresh(http, dataset="small")
    old = first["run"]
    expected = len(first["body"]["rows"])
    seen: list[dict] = []
    stop = threading.Event()
    threads = [threading.Thread(target=reader, args=(stop, seen, expected)) for _ in range(4)]
    for thread in threads:
        thread.start()
    time.sleep(1)
    second = c.refresh(http, dataset="small", publish=mode, pause_s=1.5)
    time.sleep(1)
    stop.set()
    for thread in threads:
        thread.join()
    new = second["run"]
    seen.sort(key=lambda row: row["at"])
    torn = [r for r in seen if r["run"] is None or r["rows"] != expected or r["run"] not in {old, new}]
    went_back = 0
    newest = False
    for row in seen:
        if row["run"] == new:
            newest = True
        elif newest and row["run"] == old:
            went_back += 1
    return {
        "mode": mode, "responses": len(seen), "old_run_seen": sum(r["run"] == old for r in seen),
        "new_run_seen": sum(r["run"] == new for r in seen), "torn": len(torn),
        "torn_no_report": sum(r["run"] is None for r in seen),
        "torn_wrong_rows": sum(r["run"] is not None and r["rows"] != expected for r in seen),
        "went_back_to_old": went_back, "final_equal": c.compare(second["body"]["rows"], first["body"]["rows"])["equal"],
    }  # fmt: skip


def main() -> int:
    with c.experiment("publish") as (http, out, env):
        c.dataset("small", 120_000)
        results = [scenario(http, mode) for mode in ("atomic", "in-place")]
        for row in results:
            print(row)
        c.write_csv(out / "readers.csv", results)
        atomic, naive = results
        passed = atomic["torn"] == 0 and atomic["went_back_to_old"] == 0 and atomic["new_run_seen"] > 0
        c.write_json(out / "summary.json", {
            "experiment": "dpc-lab4/publish", "environment": env, "results": results,
            "in_place_tears": naive["torn"] > 0, "passed": passed,
        })  # fmt: skip
        return 0 if passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
