"""WebSocket and SSE gateway (ROLE=gateway): gateway-a and gateway-b behind nginx (Web lab 5).

What a gateway does:
- `GET /v1/ws?ticket=` and `GET /v1/sse?ticket=`: check Origin and the one-time ticket BEFORE the connection is
  accepted, then keep the connection in the hub of this process (О5.1, Д5.3);
- read the topic `notifications` in the consumer group of its own (GROUP_ID = the gateway's name), so that every
  gateway sees every notification, and queue it for the connections of its user (О5.2); with DELIVERY=routed the
  gateway reads `notifications.<name>` instead, where the router puts only what has a route here (Д5.1);
- close the connections of a session when it ends, tell the registry which users are here (Д5.1, Д5.2),
  send a heartbeat (Д5.5), close a slow connection with 1013 (Д5.6).

A gateway knows nothing about other gateways' sockets: a notification reaches a connection only through the broker.
Writing to a socket is not a proof that the client has read it; what the client missed it reads from the feed.
"""

import asyncio
import contextlib
import json
import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime

from aiokafka.structs import ConsumerRecord
from fastapi import FastAPI, Request, WebSocket, WebSocketDisconnect
from fastapi.responses import JSONResponse, StreamingResponse

from ..platform import config, db, kafka, lifecycle, metrics, middleware, problems, service, sessions_ref, telemetry
from ..platform.jsonlog import log
from ..platform.problems import Problem
from . import feed, routes
from .hub import CLOSE_POLICY, CLOSE_RESTART, Connection, Hub, notification_frame

hub = Hub()

_CLAIM = (
    """
UPDATE ws_ticket t SET used_at = now()
 WHERE t.token_hash = %(hash)s AND t.used_at IS NULL AND t.expires_at > now() AND t.valid_until > now()
   AND """
    + sessions_ref.ALIVE.replace("%(ref)s", "t.session_ref")
    + """
RETURNING t.user_id, t.session_ref, t.valid_until"""
)


async def claim_ticket(ticket: str) -> Connection | None:
    """Use the ticket (once) and make the connection it allows. None if the ticket is wrong, used or old."""
    if not ticket or len(ticket) > 200:
        return None
    async with db.connection() as conn:
        row = await (await conn.execute(_CLAIM, {"hash": sessions_ref.hash_of(ticket)})).fetchone()
    return Connection(row["user_id"], row["session_ref"], row["valid_until"]) if row else None


async def session_alive(session_ref: str) -> bool:
    async with db.connection() as conn:
        row = await (await conn.execute(f"SELECT {sessions_ref.ALIVE} AS alive", {"ref": session_ref})).fetchone()
    return bool(row["alive"])


def origin_allowed(origin: str | None, *, required: bool) -> bool:
    if origin is None:
        return not required
    return origin == config.CLIENT_ORIGIN


# --- events from the broker


async def on_message(record: ConsumerRecord) -> None:
    try:
        event = json.loads(record.value)
        kind, data = event["type"], event["data"]
    except ValueError, KeyError, TypeError:
        log("gateway.bad_message", topic=record.topic, partition=record.partition, offset=record.offset)
        return
    if kind == "notification.created":
        hub.counters["events_received"] += 1
        hub.deliver(data["user_id"], notification_frame(data))
    elif kind == "session.ended":
        closed = hub.end_session(data["session_ref"])
        log("gateway.session_ended", connections_closed=closed)


async def _read_forever(topic: str, group_id: str) -> None:
    """Keep reading even if the broker is not up yet or restarts."""
    while True:
        try:
            await kafka.consume(topic, group_id, on_message)
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 - the reader must survive any error and retry
            log("gateway.reader_error", error=type(exc).__name__)
            await asyncio.sleep(2)


def topic() -> str:
    return f"notifications.{config.INSTANCE}" if config.DELIVERY == "routed" else "notifications"


@asynccontextmanager
async def lifespan(_: FastAPI) -> AsyncIterator[None]:
    await db.open_pool(size=8)
    metrics.gauge("gateway_connections", hub.count)
    metrics.gauge("gateway_queue_depth", hub.depth_now)
    metrics.gauge("gateway_queue_depth_max", lambda: max(hub.max_depth_seen, hub.depth_now()))
    for name, key in {
        "gateway_events_received_total": "events_received",
        "gateway_frames_queued_total": "frames_queued",
        "gateway_closed_slow_total": "closed_slow",
        "gateway_closed_session_total": "closed_session",
        "gateway_connections_opened_total": "opened",
        "gateway_refused_total": "refused",
    }.items():
        metrics.gauge(name, lambda key=key: hub.counters[key])
    tasks = [
        asyncio.create_task(_read_forever(topic(), config.GROUP_ID)),
        asyncio.create_task(routes.renew_forever(hub)),
    ]
    log("gateway.started", delivery=config.DELIVERY, topic=topic())
    yield
    hub.close_all(CLOSE_RESTART, "gateway restarts")
    for task in tasks:
        task.cancel()
    for task in tasks:
        with contextlib.suppress(asyncio.CancelledError, Exception):
            await task
    with contextlib.suppress(Exception):
        await routes.withdraw_all()
    await db.close_pool()
    log("gateway.stopped")


# --- the connection


async def _pump(conn: Connection, *, heartbeat: str) -> None:
    """Ticks of the connection: heartbeat, the end of the session. Runs until the connection is closed."""
    period = config.WS_HEARTBEAT_S
    while not conn.closed.is_set():
        await asyncio.sleep(period if period > 0 else 5.0)
        if datetime.now(UTC) >= conn.valid_until:
            conn.close(CLOSE_POLICY, "session expired")
        elif period > 0 and not conn.push(heartbeat):
            return
        elif not await session_alive(conn.session_ref):
            # the safety net of the signal from the logout route: it may be late or lost
            conn.close(CLOSE_POLICY, "session ended")


async def _register(conn: Connection) -> None:
    hub.add(conn)
    await routes.changed(hub, conn.user_id)
    # The signal of the logout can have been read before this connection was in the hub: look again.
    if not await session_alive(conn.session_ref):
        conn.close(CLOSE_POLICY, "session ended")


async def _unregister(conn: Connection) -> None:
    hub.remove(conn)
    with contextlib.suppress(Exception):
        await routes.changed(hub, conn.user_id)


def _heartbeat_frame() -> str:
    return json.dumps({"type": "heartbeat", "t": datetime.now(UTC).isoformat(timespec="seconds")})


async def websocket_endpoint(websocket: WebSocket) -> None:
    ticket = websocket.query_params.get("ticket", "")
    if not origin_allowed(websocket.headers.get("origin"), required=True):
        hub.counters["refused"] += 1
        log("ws.refused", reason="origin")
        await websocket.close(code=CLOSE_POLICY)  # before accept: the handshake gets 403
        return
    conn = await claim_ticket(ticket)
    if conn is None:
        hub.counters["refused"] += 1
        log("ws.refused", reason="ticket")
        await websocket.close(code=CLOSE_POLICY)
        return
    await websocket.accept()
    if lifecycle.is_draining():  # the gateway is going down: the client goes to the other one at once
        hub.counters["refused"] += 1
        await websocket.close(code=CLOSE_RESTART, reason="gateway restarts")
        return
    await _register(conn)
    log("ws.opened", user=conn.user_id, session=conn.session_ref[:16])
    hello = {"type": "hello", "gateway": config.INSTANCE, "heartbeat_s": config.WS_HEARTBEAT_S}
    tasks = [
        asyncio.create_task(_ws_send(websocket, conn, hello)),
        asyncio.create_task(_ws_receive(websocket, conn)),
        asyncio.create_task(_pump(conn, heartbeat=_heartbeat_frame())),
    ]
    try:
        await conn.closed.wait()
    finally:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        await _unregister(conn)
        code = conn.close_code or 1000
        with contextlib.suppress(Exception):
            await asyncio.wait_for(websocket.close(code=code, reason=conn.close_reason), 2.0)
        log("ws.closed", user=conn.user_id, code=code, reason=conn.close_reason, sent=conn.sent, depth=conn.max_depth)


async def _ws_send(websocket: WebSocket, conn: Connection, hello: dict) -> None:
    try:
        await websocket.send_text(json.dumps(hello))
        while True:
            frame = await conn.queue.get()
            await websocket.send_text(frame)
            conn.sent += 1
    except WebSocketDisconnect, RuntimeError, OSError:
        conn.close(1006, "peer gone")


async def _ws_receive(websocket: WebSocket, conn: Connection) -> None:
    """Frames of the client carry nothing we need; reading them is how a closed or dead peer is noticed."""
    try:
        while True:
            await websocket.receive_text()
    except WebSocketDisconnect, RuntimeError, OSError:
        conn.close(1006, "peer gone")


# --- Server-Sent Events (Д5.3)


def _sse_headers() -> dict[str, str]:
    return {
        "Cache-Control": "no-store",
        "X-Accel-Buffering": "no",
        "Access-Control-Allow-Origin": config.CLIENT_ORIGIN,
        "Vary": "Origin",
    }


def _sse_event(frame: str) -> str:
    data = json.loads(frame)
    if data["type"] == "notification":
        return f"id: {data['pos']}\nevent: notification\ndata: {frame}\n\n"
    return f": {data['type']}\n\n"


async def sse_endpoint(request: Request, ticket: str = "") -> StreamingResponse | JSONResponse:
    if not origin_allowed(request.headers.get("origin"), required=False):
        hub.counters["refused"] += 1
        return Problem(403, "origin-not-allowed", "This origin may not open the channel").response(request.url.path)
    conn = await claim_ticket(ticket)
    if conn is None:
        hub.counters["refused"] += 1
        return Problem(403, "ticket-not-valid", "The ticket is wrong, used or expired").response(request.url.path)
    conn.kind = "sse"
    last = request.headers.get("last-event-id") or request.query_params.get("last_event_id") or ""
    cursor = int(last) if last.isdigit() else None

    async def stream() -> AsyncIterator[str]:
        await _register(conn)
        pump = asyncio.create_task(_pump(conn, heartbeat=_heartbeat_frame()))
        applied = cursor if cursor is not None else -1
        try:
            yield f"retry: 3000\nevent: hello\ndata: {json.dumps({'gateway': config.INSTANCE})}\n\n"
            if cursor is not None:  # the browser came back: send what it missed from the feed, then go live
                async with db.connection() as db_conn:
                    for item in await feed.after(db_conn, conn.user_id, cursor, feed.PAGE_LIMIT):
                        applied = item["pos"]
                        yield _sse_event(notification_frame(item))
            while not conn.closed.is_set():
                getter = asyncio.create_task(conn.queue.get())
                closer = asyncio.create_task(conn.closed.wait())
                done, pending = await asyncio.wait({getter, closer}, return_when=asyncio.FIRST_COMPLETED)
                for task in pending:
                    task.cancel()
                if getter not in done:
                    break
                frame = getter.result()
                if (parsed := json.loads(frame))["type"] == "notification":
                    if parsed["pos"] <= applied:
                        continue
                    applied = parsed["pos"]
                conn.sent += 1
                yield _sse_event(frame)
            yield f"event: close\ndata: {json.dumps({'code': conn.close_code, 'reason': conn.close_reason})}\n\n"
        finally:
            pump.cancel()
            await _unregister(conn)
            log("sse.closed", user=conn.user_id, code=conn.close_code, sent=conn.sent)

    return StreamingResponse(stream(), media_type="text/event-stream", headers=_sse_headers())


async def users_here() -> dict[str, object]:
    """For tests and experiments: who is connected to this gateway (needs no secret, shows counts only)."""
    return {
        "gateway": config.INSTANCE,
        "connections": hub.count(),
        "users": len(hub.users()),
        "uptime_s": round(time.monotonic() - _started, 1),
    }


_started = time.monotonic()


def create_app() -> FastAPI:
    app = FastAPI(lifespan=lifespan, docs_url=None, redoc_url=None, openapi_url=None)
    middleware.install(app)
    problems.install(app)
    app.include_router(service.web_router())
    app.add_api_route("/v1/sse", sse_endpoint, methods=["GET"], response_model=None)
    app.add_api_websocket_route("/v1/ws", websocket_endpoint)
    telemetry.install(app)
    return app
