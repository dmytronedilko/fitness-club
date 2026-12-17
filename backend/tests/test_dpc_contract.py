"""contracts/dpc.openapi.yaml describes the routes the compute process really serves."""

import re

import yaml
from conftest import REPO

from fitclub.compute import entries
from fitclub.compute.app import create_app

CONTRACT = yaml.safe_load((REPO / "contracts/dpc.openapi.yaml").read_text(encoding="utf-8"))
METHODS = {"get", "post", "put", "patch", "delete"}


def operations(paths: dict) -> set[tuple[str, str]]:
    return {
        (method.upper(), re.sub(r"{[^}]+}", "{}", path))
        for path, item in paths.items()
        for method in item
        if method in METHODS
    }


def test_the_same_paths_and_methods():
    assert operations(CONTRACT["paths"]) == operations(create_app().openapi()["paths"])


def test_the_same_fields_of_the_bodies():
    for name in ("EntryCreate", "EntryAccepted", "Entry", "EntryTimings", "ClubLoad"):
        described = set(CONTRACT["components"]["schemas"][name]["properties"])
        assert described == set(getattr(entries, name).model_fields), name


def test_request_examples_are_valid_bodies():
    content = CONTRACT["paths"]["/v1/entries"]["post"]["requestBody"]["content"]
    examples = content["application/json"]["examples"]
    assert {"normal", "leave"} <= set(examples)
    for example in examples.values():
        entries.EntryCreate.model_validate({**example["value"], "entry_id": "e_1"})


def test_roles_for_the_check_of_the_course():
    paths = CONTRACT["paths"]
    assert paths["/v1/entries"]["post"]["x-course"] == "receiver"
    assert paths["/v1/entries/{id}"]["get"]["x-course"] == "request-state"
    assert paths["/v1/club-load/{club_id}"]["get"]["x-course"] == "resource-state"


def test_the_same_fields_of_the_forecast_bodies():
    from fitclub.compute import forecast

    request_fields = {field.alias or name for name, field in forecast.ComputeRequest.model_fields.items()}
    assert set(CONTRACT["components"]["schemas"]["ComputeRequest"]["properties"]) == request_fields
    assert set(CONTRACT["components"]["schemas"]["ComputeJob"]["properties"]) == set(forecast.ComputeJob.model_fields)
    assert set(CONTRACT["components"]["schemas"]["NoShowRequest"]["properties"]) == set(
        forecast.NoShowRequest.model_fields
    )


def test_compute_examples_are_valid_requests():
    from fitclub.compute import forecast

    content = CONTRACT["paths"]["/v1/compute"]["post"]["requestBody"]["content"]["application/json"]["examples"]
    assert {"normal", "asynchronous"} <= set(content)
    for example in content.values():
        forecast.ComputeRequest.model_validate(example["value"])
