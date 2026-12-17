"""Д1.4: a valid W3C traceparent is logged as trace_id, anything else is not."""

import json

import pytest
from fastapi.testclient import TestClient

from fitclub.web.app import create_app

TRACE = "4bf92f3577b34da6a3ce929d0e0e4736"
SPAN = "00f067aa0ba902b7"


def log_line(capsys, headers: dict[str, str]) -> dict:
    TestClient(create_app()).get("/health", headers=headers)
    lines = [json.loads(line) for line in capsys.readouterr().out.splitlines() if '"http.request"' in line]
    assert len(lines) == 1
    return lines[0]


@pytest.mark.parametrize(
    "value",
    [f"00-{TRACE}-{SPAN}-01", f"00-{TRACE}-{SPAN}-00", f"01-{TRACE}-{SPAN}-01-future-field"],
)
def test_a_valid_traceparent_is_logged(capsys, value):
    assert log_line(capsys, {"traceparent": value})["trace_id"] == TRACE


@pytest.mark.parametrize(
    "value",
    [
        "",
        "garbage",
        f"00-{TRACE}-{SPAN}",
        f"00-{TRACE}-{SPAN}-01-extra",
        f"ff-{TRACE}-{SPAN}-01",
        f"00-{'0' * 32}-{SPAN}-01",
        f"00-{TRACE}-{'0' * 16}-01",
        f"00-{TRACE.upper()}-{SPAN}-01",
        f"00-{TRACE[:-1]}-{SPAN}-01",
        f"00-{TRACE}-{SPAN}-zz",
    ],
)
def test_an_invalid_traceparent_is_not_logged(capsys, value):
    assert "trace_id" not in log_line(capsys, {"traceparent": value})


def test_no_header_no_field(capsys):
    assert "trace_id" not in log_line(capsys, {})
