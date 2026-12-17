"""О2.2 and Д2.4 without a database: keys, fingerprints of bodies, ETag and If-Match."""

import json

import pytest

from fitclub.platform.idempotency import check_key, fingerprint
from fitclub.platform.problems import Problem
from fitclub.web.conditional import etag, required_versions
from fitclub.web.schemas import EnrollmentCreate


def of(raw: str) -> str:
    return fingerprint(EnrollmentCreate.model_validate(json.loads(raw)))


def test_the_order_of_fields_and_the_spacing_do_not_matter():
    assert of('{"class_id": "yoga", "payment": "single"}') == of('{ "payment":"single","class_id":"yoga" }')


def test_a_default_that_is_sent_explicitly_is_the_same_request():
    assert of('{"class_id": "yoga"}') == of('{"class_id": "yoga", "on_full": "reject", "payment": "membership"}')


@pytest.mark.parametrize(
    "other",
    [
        '{"class_id": "boxing"}',
        '{"class_id": "yoga", "on_full": "waitlist"}',
        '{"class_id": "yoga", "payment": "single"}',
    ],
)
def test_a_different_request_has_a_different_fingerprint(other):
    assert of('{"class_id": "yoga"}') != of(other)


def test_no_key_is_a_400():
    with pytest.raises(Problem) as refused:
        check_key(None)
    assert (refused.value.status, refused.value.slug) == (400, "idempotency-key-required")


@pytest.mark.parametrize("key", ["", "short", "x" * 129, "with space inside", "ключ-кирилицею"])
def test_an_unusable_key_is_a_400(key):
    with pytest.raises(Problem) as refused:
        check_key(key)
    assert (refused.value.status, refused.value.slug) == (400, "idempotency-key-invalid")


@pytest.mark.parametrize("key", ["12345678", "0f6a1a52-07c5-4a39-8a5e-31c7a0d0f1aa", "x" * 128])
def test_a_usable_key_is_returned(key):
    assert check_key(key) == key


def test_no_if_match_is_a_428():
    with pytest.raises(Problem) as refused:
        required_versions(None)
    assert refused.value.status == 428


@pytest.mark.parametrize(
    ("header", "versions"),
    [
        ('"3"', [3]),
        (' "3" ', [3]),
        ('"2", "3"', [2, 3]),
        ("*", None),
        ('W/"3"', []),  # If-Match compares strongly: a weak tag never matches
        ("3", []),
        ('"abc"', []),
        ("", []),
    ],
)
def test_if_match(header, versions):
    assert required_versions(header) == versions


def test_the_etag_is_read_back():
    assert required_versions(etag(7)) == [7]
