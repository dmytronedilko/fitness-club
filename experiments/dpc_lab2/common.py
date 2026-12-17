"""Shared helpers of the DPC lab 2 experiments: the client of the forecast routes and the output of results."""

import sys
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import httpx

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "backend"))
from dpc_lab1.common import API, AUTH, REPO, environment, percentile, restart, sh, write_csv, write_json  # noqa: E402

__all__ = [
    "API", "AUTH", "REPO", "RESULTS", "client", "compute", "environment", "experiment", "median", "percentile",
    "restart", "sh", "spread", "write_csv", "write_json",
]  # fmt: skip

RESULTS = REPO / "results" / "dpc-lab2"
DAY = {"a": 0, "b": 16}


def client() -> httpx.Client:
    return httpx.Client(base_url=API, headers=AUTH, timeout=600)


def compute(http: httpx.Client, **body: Any) -> dict[str, Any]:
    """POST /v1/compute and return the result of the job; fails loudly on anything but a finished job."""
    response = http.post("/v1/compute", json=body)
    response.raise_for_status()
    job = response.json()
    assert job["state"] == "done", job
    return job["result"]


def median(values: list[float]) -> float:
    return percentile(values, 50)


def spread(values: list[float]) -> str:
    """min–max of the repeated measurements, as text for tables."""
    return f"{min(values):.3f}–{max(values):.3f}"


@contextmanager
def experiment(name: str) -> Iterator[tuple[Path, dict[str, object]]]:
    out = RESULTS / name
    out.mkdir(parents=True, exist_ok=True)
    yield out, environment()
