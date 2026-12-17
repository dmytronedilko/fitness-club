"""Д4.3: one operation as one trace: HTTP request, outbox row, publisher, worker, external system.

Tracing is switched on for app-a, app-b, publisher and worker (OTEL_ENABLED=on) and Jaeger starts (profile obs). One
charge is made through nginx. The trace id of the request is written into the outbox row as `traceparent`, the
publisher continues it and puts it into a header of the Kafka message, the worker continues it from that header
and sends it on to the simulator. Afterwards the trace is read from the API of Jaeger and its spans are listed.
"""

import time

import httpx
from common import (
    COMPOSE,
    WEB,
    charge,
    compose_up,
    enroll,
    experiment,
    sh,
    wait_final,
    wait_ready,
    write_csv,
    write_json,
)

JAEGER = "http://localhost:16686"
TRACED = ("app-a", "app-b", "publisher", "worker")


def restart(**env: str) -> None:
    compose_up(*TRACED, env=env)
    wait_ready("http://localhost:8001", "http://localhost:8002")
    for _ in range(60):
        try:
            if httpx.get(f"{WEB}/health", timeout=2).status_code == 200:
                return
        except httpx.HTTPError:
            pass
        time.sleep(0.5)


def find_trace(trace_id: str) -> list[dict]:
    """Spans of a trace as Jaeger returns them, once they have all arrived (the collector batches them)."""
    spans: list[dict] = []
    for _ in range(40):
        answer = httpx.get(f"{JAEGER}/api/traces/{trace_id}", timeout=10)
        if answer.status_code == 200 and answer.json()["data"]:
            data = answer.json()["data"][0]
            services = {pid: p["serviceName"] for pid, p in data["processes"].items()}
            spans = [
                {
                    "service": services[s["processID"]],
                    "operation": s["operationName"],
                    "span_id": s["spanID"],
                    "parent": next((r["spanID"] for r in s["references"] if r["refType"] == "CHILD_OF"), ""),
                    "start_us": s["startTime"],
                    "duration_us": s["duration"],
                }
                for s in data["spans"]
            ]
            if {"app-a", "app-b"} & {s["service"] for s in spans} and {"publisher", "worker"} <= {
                s["service"] for s in spans
            }:
                if any(s["operation"] == "external.charge" for s in spans):
                    return sorted(spans, key=lambda s: s["start_us"])
        time.sleep(1)
    return sorted(spans, key=lambda s: s["start_us"])


def main() -> None:
    with experiment("trace") as (data, out, env):
        sh(*COMPOSE, "--profile", "obs", "up", "-d", "otel-collector", "jaeger")
        time.sleep(5)
        try:
            restart(OTEL_ENABLED="on")
            (user,) = data.users(1)
            _, enrollment = enroll(data, user)
            time.sleep(2)
            started = charge(user, enrollment)
            operation = started.json()["id"]
            wait_final(user, operation)
            row = data.db.execute(
                "SELECT envelope ->> 'traceparent' FROM outbox WHERE entity_id = %s AND type = 'visit.requested'",
                (operation,),
            ).fetchone()
            traceparent = row[0]
            trace_id = traceparent.split("-")[1]
            spans = find_trace(trace_id)
        finally:
            restart()
            sh(*COMPOSE, "--profile", "obs", "stop", "otel-collector", "jaeger")
        write_csv(out / "spans.csv", spans)
        by_id = {s["span_id"]: s for s in spans}

        def parent_of(service: str, operation: str) -> str:
            span = next((s for s in spans if (s["service"], s["operation"]) == (service, operation)), None)
            above = by_id.get(span["parent"]) if span else None
            return f"{above['service']}: {above['operation']}" if above else ""

        chain = {
            "outbox.publish": parent_of("publisher", "outbox.publish"),
            "worker.visit.requested": parent_of("worker", "worker.visit.requested"),
            "external.charge": parent_of("worker", "external.charge"),
        }
        services = sorted({s["service"] for s in spans})
        names = sorted({f"{s['service']}: {s['operation']}" for s in spans})
        write_json(
            out / "summary.json",
            {
                "environment": env,
                "trace_id": trace_id,
                "traceparent_in_outbox": traceparent,
                "spans": len(spans),
                "services": services,
                "span_names": names,
                "parent_of": chain,
                "jaeger_url": f"{JAEGER}/trace/{trace_id}",
                "passed": {"publisher", "worker"} <= set(services)
                and bool({"app-a", "app-b"} & set(services))
                and chain["outbox.publish"].endswith("/visits")
                and chain["worker.visit.requested"] == "publisher: outbox.publish"
                and chain["external.charge"] == "worker: worker.visit.requested",
            },
        )
        print(services, len(spans), flush=True)
        for name in names:
            print(" ", name)


if __name__ == "__main__":
    main()
