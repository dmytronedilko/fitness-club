"""Д1.3: a rule of RFC 9110 as a test.

RFC 9110, section 15.5.6: a 405 response MUST carry an Allow header with the methods the target
resource supports. /v1/enrollments has two route functions (GET and POST), and the router's own
405 knows only the first of them, so the rule is easy to break without noticing.
"""

import pytest
from fastapi.testclient import TestClient

from fitclub.web.app import create_app


@pytest.mark.parametrize(
    ("method", "path", "allowed"),
    [
        ("PUT", "/v1/enrollments", {"GET", "POST"}),
        ("DELETE", "/v1/enrollments", {"GET", "POST"}),
        ("PUT", "/v1/enrollments/some-id", {"GET", "PATCH"}),
        ("GET", "/v1/enrollments/some-id/cancel", {"POST"}),
        ("POST", "/v1/classes", {"GET"}),
        ("DELETE", "/v1/classes/class-yoga", {"GET"}),
    ],
)
def test_405_lists_every_method_of_the_resource(method, path, allowed):
    response = TestClient(create_app()).request(method, path)
    assert response.status_code == 405
    assert response.headers["content-type"] == "application/problem+json"
    assert {m.strip() for m in response.headers["allow"].split(",")} == allowed


def test_an_unknown_path_is_a_404_not_a_405():
    assert TestClient(create_app()).put("/v1/nothing-here").status_code == 404
