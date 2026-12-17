"""О1.3: contracts/web.openapi.yaml describes the routes the application really serves."""

import pytest
import yaml
from conftest import REPO
from pydantic import ValidationError

from fitclub.web import schemas
from fitclub.web.app import create_app

CONTRACT = yaml.safe_load((REPO / "contracts/web.openapi.yaml").read_text(encoding="utf-8"))
METHODS = {"get", "post", "put", "patch", "delete"}


def operations(paths: dict) -> set[tuple[str, str]]:
    # path parameters are compared by position: the contract says {id}, the code {class_id}
    import re

    return {
        (method.upper(), re.sub(r"{[^}]+}", "{}", path))
        for path, item in paths.items()
        for method in item
        if method in METHODS
    }


def test_the_same_paths_and_methods():
    assert operations(CONTRACT["paths"]) == operations(create_app().openapi()["paths"])


def test_the_same_fields_of_the_bodies():
    for name in (
        "GymClass",
        "Enrollment",
        "EnrollmentPage",
        "EnrollmentCreate",
        "EnrollmentUpdate",
        "Money",
        "Club",
        "ClassSummary",
        "Credentials",
        "SessionInfo",
        "TokenInfo",
        "Me",
    ):
        described = set(CONTRACT["components"]["schemas"][name]["properties"])
        assert described == set(getattr(schemas, name).model_fields), name


def test_every_request_example_is_a_valid_body():
    operation = CONTRACT["paths"]["/v1/enrollments"]["post"]
    examples = operation["requestBody"]["content"]["application/json"]["examples"]
    assert {"normal", "scarce", "missing"} <= set(examples)
    assert examples["scarce"]["x-capacity"] == 1
    for example in examples.values():
        schemas.EnrollmentCreate.model_validate(example["value"])


def test_the_update_examples():
    examples = CONTRACT["paths"]["/v1/enrollments/{id}"]["patch"]["requestBody"]["content"]["application/json"]
    schemas.EnrollmentUpdate.model_validate(examples["examples"]["normal"]["value"])
    with pytest.raises(ValidationError):
        schemas.EnrollmentUpdate.model_validate(examples["examples"]["forbidden"]["value"])


def test_roles_for_the_check_of_the_course():
    paths = CONTRACT["paths"]
    assert paths["/v1/enrollments"]["post"]["x-course"] == "main"
    assert paths["/v1/enrollments"]["get"]["x-course"] == "list"
    assert paths["/v1/enrollments/{id}"]["get"]["x-course"] == "object"
    assert paths["/v1/enrollments/{id}"]["patch"]["x-course"] == "update"
    assert paths["/v1/enrollments/{id}/cancel"]["post"]["x-course"] == "cancel"
    assert paths["/v1/classes/{id}/close"]["post"]["x-course"] == "staff-action"
