"""Д4.1, Д4.2: contracts/asyncapi.yaml describes every topic, and the events the code makes fit it."""

import json
import re
import uuid

import jsonschema
import yaml
from conftest import REPO

from fitclub.platform import outbox

SPEC = yaml.safe_load((REPO / "contracts/asyncapi.yaml").read_text(encoding="utf-8"))
COMPOSE = (REPO / "compose.yaml").read_text(encoding="utf-8")
MESSAGES = SPEC["components"]["messages"]
SCHEMAS = SPEC["components"]["schemas"]

SAMPLES = {
    "enrollment.created": {"enrollment_id": "e", "class_id": "c", "user_id": "u", "status": "waiting"},
    "seat.offered": {
        "enrollment_id": "e", "class_id": "c", "user_id": "u", "offer_expires_at": "2026-01-01T10:00:00+00:00",
    },
    "visit.requested": {"operation_id": "o", "enrollment_id": "e", "class_id": "c", "user_id": "u"},
    "visit.charged": {
        "operation_id": "o", "enrollment_id": "e", "user_id": "u", "effect_id": "f", "class_credits_left": 3,
    },
    "class.cancelled": {"class_id": "c", "trainer_id": "t", "affected": [{"id": "e", "user_id": "u"}]},
    "seat.released": {"enrollment_id": "e", "class_id": "c", "user_id": "u", "reason": "expired"},
    "event.quarantined": {"event": {"id": "x"}, "reason": "why", "attempts": 3},
    "notification.created": {
        "user_id": "u", "pos": 3, "kind": "seat.offered", "payload": {"class_id": "c"},
        "created_at": "2026-01-01T10:00:00+00:00",
    },
    "session.ended": {"user_id": "u", "session_ref": "session:abc"},
}  # fmt: skip


def resolve(node):
    """Follow `$ref` and `allOf` into one list of schemas to validate against."""
    if "$ref" in node:
        target = SPEC
        for part in node["$ref"].removeprefix("#/").split("/"):
            target = target[part]
        return resolve(target)
    if "allOf" in node:
        return [schema for part in node["allOf"] for schema in resolve(part)]
    return [node]


def validate(instance, node) -> None:
    for schema in resolve(node):
        resolver = jsonschema.Draft202012Validator({**schema, "components": SPEC["components"]})
        errors = [error.message for error in resolver.iter_errors(instance)]
        assert not errors, errors


def test_every_topic_of_the_stand_is_a_channel():
    topics = set(re.search(r'TOPICS: "([^"]+)"', COMPOSE).group(1).split())
    kafka = {channel["address"] for channel in SPEC["channels"].values() if "ws" not in channel.get("bindings", {})
             and not channel["address"].startswith("/")}  # fmt: skip
    assert {name.split(":")[0] for name in topics} == kafka


def test_every_reference_leads_somewhere():
    text = (REPO / "contracts/asyncapi.yaml").read_text(encoding="utf-8")
    for ref in re.findall(r'\$ref: "(#/[^"]+)"', text):
        node = SPEC
        for part in ref.removeprefix("#/").split("/"):
            assert part in node, ref
            node = node[part]


def test_every_event_type_the_code_publishes_is_a_message_of_its_topic():
    pairs = {
        (MESSAGES[key["$ref"].rsplit("/", 1)[-1]]["name"], channel["address"])
        for channel in SPEC["channels"].values()
        for key in channel.get("messages", {}).values()
    }
    for event_type, topic in outbox.TOPICS.items():
        assert (event_type, topic) in pairs, event_type
    assert ("event.quarantined", outbox.DLQ) in pairs


def test_the_websocket_channels_describe_the_frames_the_gateway_sends():
    from fitclub.realtime.hub import notification_frame

    frame = json.loads(notification_frame(SAMPLES["notification.created"]))
    validate(frame, MESSAGES["SocketNotification"]["payload"])
    assert {m["$ref"].rsplit("/", 1)[-1] for m in SPEC["channels"]["liveSocket"]["messages"].values()} == {
        "SocketHello",
        "SocketHeartbeat",
        "SocketNotification",
    }


def test_events_made_by_the_code_are_valid_cloudevents_of_the_described_shape():
    for event_type, data in SAMPLES.items():
        event = outbox.envelope(event_type, "entity-1", 2, data)
        uuid.UUID(event["id"])
        validate(event, MESSAGES[_message_of(event_type)]["payload"])


def test_a_wrong_event_is_not_accepted_by_the_description():
    event = outbox.envelope("visit.charged", "o", 1, {"operation_id": "o"})  # the rest of the fields is missing
    try:
        validate(event, MESSAGES["VisitCharged"]["payload"])
    except AssertionError:
        return
    raise AssertionError("an incomplete event passed the schema")


def _message_of(event_type: str) -> str:
    return next(key for key, message in MESSAGES.items() if message["name"] == event_type)
