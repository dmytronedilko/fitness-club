"""Checks of compose.yaml that do not need Docker."""

import json
import shlex

import pytest
import yaml
from conftest import REPO

SERVICES = yaml.safe_load((REPO / "compose.yaml").read_text(encoding="utf-8"))["services"]
RAY_NODES = sorted(name for name, s in SERVICES.items() if s.get("environment", {}).get("ROLE") == "ray")


@pytest.mark.parametrize("name", RAY_NODES)
def test_ray_args_survive_shell_splitting(name):
    # ROLE=ray splits RAY_ARGS with shlex, which eats unprotected quotes of a JSON value
    for arg in shlex.split(SERVICES[name]["environment"]["RAY_ARGS"]):
        if arg.startswith("--resources="):
            json.loads(arg.removeprefix("--resources="))


@pytest.mark.parametrize("name", RAY_NODES)
def test_ray_nodes_do_not_get_the_client_address(name):
    assert "RAY_ADDRESS" not in SERVICES[name]["environment"]
