"""DPC lab 3, Д3.2: the integral of lab 2 as tasks of Ray on the nodes of the cluster."""

import os

import httpx
import pytest

pytestmark = [pytest.mark.stack, pytest.mark.ray]

API = os.environ.get("DPC_URL", "http://localhost:8000")
AUTH = {"Authorization": f"Bearer {os.environ.get('API_TOKEN', 'dev-token')}"}
DAY = {"a": 0, "b": 16, "n": 400_000}


@pytest.fixture
def http():
    with httpx.Client(base_url=API, headers=AUTH, timeout=300) as client:
        if client.get("/metrics").json().get("entries", {}).get("execution") != "ray":
            pytest.skip("compute runs with EXECUTION=local")
        yield client


def test_the_ray_value_equals_the_local_one_and_parts_ran_on_several_nodes(http):
    local = http.post("/v1/compute", json={**DAY, "workers": 4}).json()["result"]
    ray = http.post("/v1/compute", json={**DAY, "workers": 4, "backend": "ray"}).json()["result"]
    assert ray["backend"] == "ray" and ray["within_tolerance"]
    assert ray["value"] == pytest.approx(local["value"], rel=1e-12)
    assert len({part["node"] for part in ray["busy"]}) >= 2


def test_ray_does_not_share_a_sum_between_nodes(http):
    answer = http.post("/v1/compute", json={**DAY, "workers": 2, "backend": "ray", "mode": "lock"})
    assert answer.status_code == 422 and answer.json()["type"].endswith("/unsupported-on-ray")
