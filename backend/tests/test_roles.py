import pytest
from fastapi.testclient import TestClient

from fitclub import main


def test_every_planned_role_is_known():
    roles = set(main.HTTP_ROLES) | set(main.PROCESS_ROLES)
    assert roles == {"api", "compute", "gateway", "publisher", "worker", "router", "coordinator", "ray"}


def test_unknown_role_exits_with_a_message():
    with pytest.raises(SystemExit, match="unknown ROLE"):
        main.main("nonsense")


def test_ray_role_needs_arguments(monkeypatch):
    monkeypatch.delenv("RAY_ARGS", raising=False)
    with pytest.raises(SystemExit, match="RAY_ARGS"):
        main.main("ray")


@pytest.mark.parametrize("role", sorted(main.HTTP_ROLES))
def test_http_roles_build_an_app_with_health(role):
    client = TestClient(main.HTTP_ROLES[role]())  # no lifespan: /health needs neither database nor broker
    assert client.get("/health").status_code == 200
