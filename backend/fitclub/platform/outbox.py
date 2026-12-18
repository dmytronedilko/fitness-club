"""Transactional outbox (Web lab 4, О4.2) and the format of events (CloudEvents 1.0, Д4.1).

`add` is called inside the transaction that changes the domain state, so an event exists exactly when the
change does. Nothing here talks to the broker: the publisher (ROLE=publisher) reads the table later.

An event is a CloudEvents structured message: `id` is stable (a second publication or a replay from
quarantine carries the same one), `type` names the fact, `subject` is the id of the entity, `time` is the
moment of the change. Extensions: `entityversion` (version of the entity after the change) and
`traceparent` (the trace of the request that made the change, Д4.3).
"""

import uuid
from datetime import UTC, datetime
from typing import Any

from psycopg import AsyncConnection
from psycopg.types.json import Jsonb

from . import config

SOURCE = "/fitclub/web"
DOMAIN_EVENTS = "domain-events"
SEAT_EVENTS = "seat-events"
NOTIFICATIONS = "notifications"
DLQ = "domain-events.dlq"

# which topic carries which type
TOPICS = {
    "enrollment.created": DOMAIN_EVENTS,
    "seat.offered": DOMAIN_EVENTS,
    "visit.requested": DOMAIN_EVENTS,
    "visit.charged": DOMAIN_EVENTS,
    "class.cancelled": DOMAIN_EVENTS,
    "seat.released": SEAT_EVENTS,
    "seat.assigned": SEAT_EVENTS,
    "notification.created": NOTIFICATIONS,
    "session.ended": NOTIFICATIONS,
}


def traceparent() -> str | None:
    """The W3C trace context of the current span, if tracing is on and there is one."""
    if not config.OTEL_ENABLED:
        return None
    from opentelemetry import trace

    context = trace.get_current_span().get_span_context()
    if not context.is_valid:
        return None
    return f"00-{context.trace_id:032x}-{context.span_id:016x}-{int(context.trace_flags):02x}"


def envelope(
    event_type: str, entity_id: str, version: int, data: dict[str, Any], *, event_id: str | None = None
) -> dict[str, Any]:
    body: dict[str, Any] = {
        "specversion": "1.0",
        "id": event_id or str(uuid.uuid4()),
        "source": SOURCE,
        "type": event_type,
        "subject": entity_id,
        "time": datetime.now(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z"),
        "datacontenttype": "application/json",
        "entityversion": version,
        "data": data,
    }
    if (parent := traceparent()) is not None:
        body["traceparent"] = parent
    return body


async def add(
    conn: AsyncConnection,
    event_type: str,
    entity_id: str,
    version: int,
    data: dict[str, Any],
    *,
    topic: str | None = None,
    key: str | None = None,
) -> str:
    """Write one event into the outbox of the current transaction. Returns the id of the event."""
    body = envelope(event_type, entity_id, version, data)
    await conn.execute(
        """INSERT INTO outbox (id, topic, message_key, type, entity_id, entity_version, envelope)
           VALUES (%s, %s, %s, %s, %s, %s, %s)""",
        (body["id"], topic or TOPICS[event_type], key or entity_id, event_type, entity_id, version, Jsonb(body)),
    )
    return body["id"]
