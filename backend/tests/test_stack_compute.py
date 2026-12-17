"""DPC lab 2 on the running stand: the forecasts of the administrator over HTTP.

The stand must run with the defaults (COMPUTE_MAX_JOBS=2, FORECAST_BASE=30, FORECAST_PEAK=90). The tests
start processes of the container `compute`, so they run one after another.
"""

import os
import time

import httpx
import pytest

pytestmark = pytest.mark.stack

API = os.environ.get("DPC_URL", "http://localhost:8000")
AUTH = {"Authorization": f"Bearer {os.environ.get('API_TOKEN', 'dev-token')}"}
DAY = {"a": 0, "b": 16, "n": 400_000}


@pytest.fixture
def http():
    with httpx.Client(base_url=API, headers=AUTH, timeout=120) as client:
        yield client


@pytest.mark.parametrize("workers", [1, 2, 4])
def test_the_integral_is_the_same_for_every_number_of_processes(http, workers):
    response = http.post("/v1/compute", json={**DAY, "workers": workers})
    assert response.status_code == 200
    job = response.json()
    assert job["state"] == "done" and job["active_parts"] == 0
    result = job["result"]
    assert result["workers"] == workers and result["within_tolerance"]
    assert result["value"] == pytest.approx(1200.0, rel=1e-12)
    assert result["reference"] == pytest.approx(1200.0, rel=1e-12)
    assert response.headers["Location"] == f"/v1/compute/{job['id']}"


def test_the_finished_computation_can_be_read_again(http):
    job = http.post("/v1/compute", json={**DAY, "workers": 2}).json()
    again = http.get(f"/v1/compute/{job['id']}")
    assert again.status_code == 200 and again.json() == job


def test_every_rule_and_order_is_within_its_tolerance(http):
    for method in ("midpoint", "trapezoid", "simpson"):
        for order in ("naive", "pairwise", "kahan"):
            body = {"a": 0, "b": 5, "n": 20_000, "workers": 2, "method": method, "order": order}
            result = http.post("/v1/compute", json=body).json()["result"]
            assert result["within_tolerance"], (method, order, result["error"], result["tolerance"])


def test_a_lock_protects_the_shared_sum_and_without_it_updates_are_lost(http):
    body = {**DAY, "n": 200_000, "workers": 4, "order": "naive", "portion": 1}
    protected = http.post("/v1/compute", json={**body, "mode": "lock"}).json()["result"]
    unprotected = http.post("/v1/compute", json={**body, "mode": "none"}).json()["result"]
    assert protected["within_tolerance"] and abs(protected["lost_sum"]) < 1e-6
    assert unprotected["lost_sum"] > 1e-3 and not unprotected["within_tolerance"]


def test_richardson_is_added_on_request(http):
    body = {"a": 0, "b": 5, "n": 200, "workers": 2, "method": "trapezoid", "richardson": True}
    result = http.post("/v1/compute", json=body).json()["result"]
    assert result["richardson"]["n"] == [200, 400] and result["richardson"]["order"] == 2
    assert result["richardson"]["error"] < result["error"] / 50


def test_an_asynchronous_computation_is_cancelled_within_a_second(http):
    accepted = http.post("/v1/compute", json={**DAY, "n": 300_000_000, "workers": 4, "async": True})
    assert accepted.status_code == 202
    job_id = accepted.json()["id"]
    assert accepted.headers["Location"] == f"/v1/compute/{job_id}"
    time.sleep(0.5)
    running = http.get(f"/v1/compute/{job_id}").json()
    assert running["state"] == "running" and running["active_parts"] == 4 and running["result"] is None

    began = time.monotonic()
    assert http.delete(f"/v1/compute/{job_id}").status_code == 202
    while http.get(f"/v1/compute/{job_id}").json()["active_parts"]:
        assert time.monotonic() - began < 1.0
    after = http.get(f"/v1/compute/{job_id}").json()
    assert after["active_parts"] == 0 and after["result"] is None
    assert after["state"] in ("running", "cancelled")  # the thread of the job closes the state a moment later
    time.sleep(0.3)
    assert http.get(f"/v1/compute/{job_id}").json()["state"] == "cancelled"


def test_more_computations_than_the_limit_are_refused_and_the_slot_is_freed(http):
    heavy = {**DAY, "n": 300_000_000, "workers": 1, "async": True}
    ids = [http.post("/v1/compute", json=heavy).json()["id"] for _ in range(2)]
    refused = http.post("/v1/compute", json=heavy)
    assert refused.status_code == 429 and refused.headers["Retry-After"] == "1"
    assert refused.json()["type"].endswith("/compute-busy")
    for job_id in ids:
        http.delete(f"/v1/compute/{job_id}")
    time.sleep(1.0)
    assert http.post("/v1/compute", json={**DAY, "workers": 1}).status_code == 200


@pytest.mark.parametrize(
    ("body", "slug"),
    [
        ({**DAY, "workers": 3}, "invalid-request"),
        ({**DAY, "workers": 2, "colour": "red"}, "invalid-request"),
        ({"a": 5, "b": 5, "n": 10, "workers": 1}, "invalid-interval"),
        ({"a": 0, "b": 20, "n": 10, "workers": 1}, "invalid-request"),
        ({"a": 0, "b": 16, "n": 11, "workers": 1, "method": "simpson"}, "odd-n"),
        ({"a": 0, "b": 16, "n": 10**10, "workers": 1}, "n-too-large"),
    ],
)
def test_a_wrong_request_is_a_problem_and_starts_nothing(http, body, slug):
    response = http.post("/v1/compute", json=body)
    assert response.status_code == 422
    assert response.headers["content-type"].startswith("application/problem+json")
    assert response.json()["type"].endswith("/" + slug)


def test_an_unknown_computation_is_404(http):
    assert http.get("/v1/compute/nobody").status_code == 404
    assert http.delete("/v1/compute/nobody").status_code == 404


def test_the_forecast_routes_need_the_token():
    for method, path in (("POST", "/v1/compute"), ("GET", "/v1/compute/x"), ("GET", "/v1/histogram")):
        assert httpx.request(method, API + path, json={} if method == "POST" else None).status_code == 401


def test_the_parallel_histogram_equals_the_one_made_by_one_process(http):
    one = http.get("/v1/histogram", params={"workers": 1, "n": 200_000}).json()
    many = http.get("/v1/histogram", params={"workers": 4, "n": 200_000}).json()
    assert one["histogram"] == many["histogram"] and one["minutes_sum"] == many["minutes_sum"]
    assert one["total"] == many["total"] == 200_000


def test_the_histogram_of_the_ledger_counts_the_real_stays(http):
    response = http.get("/v1/histogram", params={"source": "ledger", "workers": 2})
    assert response.status_code == 200
    body = response.json()
    assert body["total"] == sum(row["count"] for row in body["histogram"])


def test_the_no_show_forecast_reads_the_schedule_and_does_not_depend_on_processes(http):
    body = {"samples": 4000, "horizon_days": 60, "seed": 3}
    one = http.post("/v1/forecasts/no-shows", json={**body, "workers": 1}).json()
    four = http.post("/v1/forecasts/no-shows", json={**body, "workers": 4}).json()
    assert len(one["classes"]) >= 4
    assert one["classes"] == four["classes"] and one["total"] == four["total"]
    for row in one["classes"]:
        assert row["bookings"] == row["capacity"]
        assert row["no_shows"]["exact_mean"] == pytest.approx(row["capacity"] * 0.12)
    assert one["total"]["error"] < 5 * one["total"]["exact_stderr"]


def test_no_classes_in_the_horizon_is_404(http):
    response = http.post("/v1/forecasts/no-shows", json={"horizon_days": 1, "samples": 100})
    assert response.status_code == 404
