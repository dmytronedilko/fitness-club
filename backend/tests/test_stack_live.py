"""Lab 5 on the running stand (profiles core and rt): tickets, two gateways, the feed, logout, slow clients, SSE."""

import asyncio
import base64
import hashlib
import json
import os
import secrets
import socket
import time
import uuid

import httpx
import psycopg
import pytest
import websockets
from psycopg.rows import dict_row
from test_stack_enrollments import APP_A, DB, SESSIONS, WEB, Stand, assert_problem, auth, enroll, get

from fitclub.realtime import feed
from fitclub.realtime.reference_client import LiveClient
from fitclub.web import tokens

pytestmark = pytest.mark.stack

ORIGIN = os.environ.get("CLIENT_ORIGIN", "http://localhost:8081")
GATEWAY_A = os.environ.get("GATEWAY_A_URL", "http://localhost:8091")
GATEWAY_B = os.environ.get("GATEWAY_B_URL", "http://localhost:8092")
WS_A, WS_B = GATEWAY_A.replace("http", "ws", 1), GATEWAY_B.replace("http", "ws", 1)


@pytest.fixture
def stand():
    s = Stand()
    yield s
    s.close()


def run(coro):
    return asyncio.run(coro)


def client(user: str, **fields) -> LiveClient:
    return LiveClient(api=WEB, headers=auth(user), origin=ORIGIN, **fields)


def new_session(stand: Stand, user: str) -> str:
    """Another cookie session of the same user; returns the cookie header value."""
    token = secrets.token_urlsafe(32)
    stand.db.execute(
        "INSERT INTO session (token_hash, user_id, expires_at) VALUES (%s, %s, now() + interval '1 hour')",
        (hashlib.sha256(token.encode()).hexdigest(), user),
    )
    return f"session={token}"


async def _notify(user: str, kind: str = "seat.offered", payload: dict | None = None, *, publish: bool = True) -> int:
    async with await psycopg.AsyncConnection.connect(DB, row_factory=dict_row) as conn:
        async with conn.transaction():
            pos = await feed.append(conn, user, kind, payload or {"n": 1}, str(uuid.uuid4()))
            if not publish:  # the row exists, the event never leaves the database: a lost push
                await conn.execute("DELETE FROM outbox WHERE entity_id = %s AND entity_version = %s", (user, pos))
    assert pos is not None
    return pos


def notify(user: str, kind: str = "seat.offered", payload: dict | None = None, *, publish: bool = True) -> int:
    return run(_notify(user, kind, payload, publish=publish))


def ticket_of(user: str, headers: dict | None = None) -> str:
    response = httpx.post(f"{WEB}/v1/ws-tickets", headers={**(headers or auth(user)), "Origin": ORIGIN})
    assert response.status_code == 201, response.text
    return response.json()["ticket"]


async def refused(url: str, origin: str | None = ORIGIN) -> int:
    """The HTTP status the handshake was answered with, when it was refused."""
    try:
        socket_ = await websockets.connect(url, origin=origin, ping_interval=None)
    except websockets.exceptions.InvalidStatus as error:
        return error.response.status_code
    await socket_.close()
    raise AssertionError("the connection was accepted")


# --- О5.1 tickets and the handshake


def test_a_ticket_is_given_to_the_logged_in_user_and_lives_30_seconds(stand):
    user = stand.user()
    response = httpx.post(f"{WEB}/v1/ws-tickets", headers={**auth(user), "Origin": ORIGIN})
    assert response.status_code == 201
    body = response.json()
    assert len(body["ticket"]) >= 32
    assert response.headers["cache-control"] == "no-store"
    left = stand.db.execute(
        "SELECT extract(epoch FROM expires_at - now()) FROM ws_ticket WHERE user_id = %s", (user,)
    ).fetchone()[0]
    assert 25 < left <= 30
    assert_problem(httpx.post(f"{WEB}/v1/ws-tickets", headers={"Origin": ORIGIN}), 401, "unauthenticated")
    assert_problem(
        httpx.post(f"{WEB}/v1/ws-tickets", headers={**auth(user), "Origin": "http://evil.example"}),
        403,
        "cross-origin-request",
    )


def test_the_handshake_is_refused_before_it_is_accepted_for_a_bad_ticket_or_origin(stand):
    user = stand.user()

    async def scenario():
        assert await refused(f"{WS_A}/v1/ws?ticket=nonsense") == 403
        assert await refused(f"{WS_A}/v1/ws") == 403
        good = ticket_of(user)
        # a foreign origin and a missing one are refused, and they do not use the ticket up
        assert await refused(f"{WS_A}/v1/ws?ticket={good}", origin="http://evil.example") == 403
        assert await refused(f"{WS_A}/v1/ws?ticket={good}", origin=None) == 403
        socket_ = await websockets.connect(f"{WS_A}/v1/ws?ticket={good}", origin=ORIGIN, ping_interval=None)
        assert json.loads(await socket_.recv())["type"] == "hello"
        await socket_.close()
        # one time only
        assert await refused(f"{WS_B}/v1/ws?ticket={good}") == 403
        # and not after 30 seconds
        late = ticket_of(user)
        stand.db.execute("UPDATE ws_ticket SET expires_at = now() - interval '1 second' WHERE user_id = %s", (user,))
        assert await refused(f"{WS_A}/v1/ws?ticket={late}") == 403

    run(scenario())


def test_through_nginx_the_connection_gets_to_a_gateway(stand):
    user = stand.user()

    async def scenario():
        a = client(user)
        await a.connect()
        assert a.hello["gateway"] in {"gateway-a", "gateway-b"}
        await a.close()

    run(scenario())


# --- О5.2 delivery through two gateways


def test_a_notification_reaches_two_clients_of_one_user_on_different_gateways_and_nobody_else(stand):
    user, other = stand.user(), stand.user()
    class_id = stand.gym_class()

    async def scenario():
        on_a, on_b = client(user, gateway=WS_A), client(user, gateway=WS_B)
        stranger = client(other, gateway=WS_A)
        for c in (on_a, on_b, stranger):
            await c.connect()
        assert (on_a.hello["gateway"], on_b.hello["gateway"]) == ("gateway-a", "gateway-b")
        # the real chain: enrolling -> outbox -> worker -> notification + outbox -> publisher -> topic -> gateways
        assert enroll(user, class_id).status_code == 201
        assert await on_a.wait_for(1) and await on_b.wait_for(1)
        assert [i["kind"] for i in on_a.items] == [i["kind"] for i in on_b.items] == ["enrollment.confirmed"]
        assert on_a.items[0]["pos"] == on_b.items[0]["pos"] == 1
        assert on_a.items[0]["payload"]["class_id"] == class_id
        await asyncio.sleep(2)
        assert stranger.items == [] and stranger.frames_seen == 0
        # the same event once more (a second publication): both gateways push it, neither client applies it twice
        envelope = stand.db.execute(
            "SELECT envelope FROM outbox WHERE type = 'notification.created' AND entity_id = %s", (user,)
        ).fetchone()[0]
        stand.db.execute(
            """INSERT INTO outbox (id, topic, message_key, type, entity_id, entity_version, envelope)
               VALUES (%s, 'notifications', %s, 'notification.created', %s, 1, %s)""",
            (envelope["id"], user, user, json.dumps(envelope)),
        )
        for _ in range(60):
            if on_a.repeats_dropped and on_b.repeats_dropped:
                break
            await asyncio.sleep(0.25)
        assert on_a.repeats_dropped == on_b.repeats_dropped == 1
        assert len(on_a.items) == len(on_b.items) == 1
        for c in (on_a, on_b, stranger):
            await c.close()

    run(scenario())


def test_positions_of_one_user_grow_by_one_and_are_never_visible_out_of_order(stand):
    user = stand.user()
    count = 24

    async def writer(pause: float) -> None:
        async with await psycopg.AsyncConnection.connect(DB, row_factory=dict_row) as conn:
            async with conn.transaction():
                await feed.append(conn, user, "seat.offered", {"w": 1}, str(uuid.uuid4()))
                await asyncio.sleep(pause)  # the counter row stays locked: the next writer waits for the commit

    async def reader(done: asyncio.Event) -> list[list[int]]:
        seen = []
        async with await psycopg.AsyncConnection.connect(DB, autocommit=True) as conn:
            while not done.is_set():
                rows = await (
                    await conn.execute("SELECT pos FROM notifications WHERE user_id = %s", (user,))
                ).fetchall()
                seen.append(sorted(r[0] for r in rows))
                await asyncio.sleep(0.005)
            rows = await (await conn.execute("SELECT pos FROM notifications WHERE user_id = %s", (user,))).fetchall()
            seen.append(sorted(r[0] for r in rows))
        return seen

    async def scenario():
        done = asyncio.Event()
        watching = asyncio.create_task(reader(done))
        await asyncio.gather(*(writer(0.02 * (i % 3)) for i in range(count)))
        done.set()
        return await watching

    snapshots = run(scenario())
    assert snapshots[-1] == list(range(1, count + 1))
    assert all(s == list(range(1, len(s) + 1)) for s in snapshots), "a later position was visible before an earlier one"
    positions = stand.db.execute(
        "SELECT entity_version FROM outbox WHERE type = 'notification.created' AND entity_id = %s ORDER BY seq", (user,)
    ).fetchall()
    assert [p[0] for p in positions] == list(range(1, count + 1)), "the outbox order differs from the feed order"


# --- О5.3 the feed


def test_the_feed_has_head_pages_and_belongs_to_its_owner(stand):
    user, other = stand.user(), stand.user()
    assert get("/v1/me/notifications/head", user).json() == {"head": 0}
    assert get("/v1/me/notifications", user).json() == {"items": [], "head": 0, "has_more": False}
    for n in range(1, 8):
        assert notify(user, payload={"n": n}, publish=False) == n
    assert get("/v1/me/notifications/head", user).json() == {"head": 7}
    page = get("/v1/me/notifications", user, after=2, limit=3).json()
    assert [i["pos"] for i in page["items"]] == [3, 4, 5] and page["has_more"] and page["head"] == 7
    last = get("/v1/me/notifications", user, after=5, limit=3).json()
    assert [i["pos"] for i in last["items"]] == [6, 7] and not last["has_more"]
    assert [i["pos"] for i in get("/v1/me/notifications", user, limit=3).json()["items"]] == [5, 6, 7]
    assert get("/v1/me/notifications", user, after=7).json()["items"] == []
    # another user sees neither items nor positions of this one
    assert get("/v1/me/notifications", other).json()["items"] == []
    assert get("/v1/me/notifications/head", other).json() == {"head": 0}
    assert_problem(get("/v1/me/notifications", user, after=99), 400, "cursor-from-the-future")
    assert get("/v1/me/notifications", user, after=-1).status_code == 422
    assert_problem(httpx.get(f"{WEB}/v1/me/notifications"), 401, "unauthenticated")


def test_a_cursor_older_than_the_retention_is_gone_and_the_client_goes_on_from_the_current_state(stand):
    user = stand.user()
    for n in range(1, 7):
        notify(user, payload={"n": n}, publish=False)
    stand.db.execute(
        "UPDATE notifications SET created_at = now() - interval '8 days' WHERE user_id = %s AND pos <= 4", (user,)
    )

    async def purge() -> int:
        async with await psycopg.AsyncConnection.connect(DB, row_factory=dict_row, autocommit=True) as conn:
            return await feed.purge(conn)

    assert run(purge()) >= 4
    assert_problem(get("/v1/me/notifications", user, after=0), 410, "cursor-expired")
    assert_problem(get("/v1/me/notifications", user, after=3), 410, "cursor-expired")
    assert [i["pos"] for i in get("/v1/me/notifications", user, after=4).json()["items"]] == [5, 6]

    async def scenario():
        stale = client(user)
        stale.applied = 2  # it remembers a position that is not kept any more
        await stale.connect()
        assert stale.resets == 1 and stale.applied == 6
        assert [i["pos"] for i in stale.items] == [5, 6]
        await _notify(user)
        assert await stale.wait_for(7)
        await stale.close()

    run(scenario())


def test_a_notification_made_between_the_subscription_and_the_head_is_applied_once(stand):
    user = stand.user()

    async def scenario():
        c = client(user, gateway=WS_A)
        await c.open()  # subscribed, nothing is read yet
        await _notify(user, payload={"when": "after the subscription, before the head"})
        for _ in range(40):  # let the push arrive in the buffer
            if c._buffer:
                break
            await asyncio.sleep(0.1)
        assert [f["pos"] for f in c._buffer] == [1]
        await c.sync()
        assert [i["pos"] for i in c.items] == [1]
        assert c.repeats_dropped == 1  # the history had it, the buffered copy was dropped
        await c.close()

    run(scenario())


def test_a_notification_made_after_the_head_was_read_comes_from_the_buffer(stand):
    user = stand.user()
    notify(user, payload={"n": 0}, publish=False)

    class Racing(LiveClient):
        async def _read_history(self, head: int) -> None:
            await super()._read_history(head)  # the history up to the head is read ...
            await _notify(user, payload={"when": "after the head"})  # ... and only now a new one is committed
            for _ in range(40):
                if self._buffer:
                    break
                await asyncio.sleep(0.1)

    async def scenario():
        c = Racing(api=WEB, headers=auth(user), origin=ORIGIN, gateway=WS_A)
        await c.open()
        await c.sync()
        assert [i["pos"] for i in c.items] == [1, 2]
        await c.close()

    run(scenario())


def test_after_a_disconnect_the_client_reads_what_it_missed_without_repeats(stand):
    user = stand.user()

    async def scenario():
        c = client(user, gateway=WS_B)
        await c.connect()
        await _notify(user)
        assert await c.wait_for(1)
        await c._socket.close()
        for _ in range(4):
            await _notify(user)
        await c.reconnect()
        assert [i["pos"] for i in c.items] == [1, 2, 3, 4, 5]
        await _notify(user)
        assert await c.wait_for(6)
        assert [i["pos"] for i in c.items] == [1, 2, 3, 4, 5, 6]
        await c.close()

    run(scenario())


def test_a_lost_push_is_a_gap_that_is_read_from_the_feed_not_guessed(stand):
    user = stand.user()

    async def scenario():
        c = client(user, gateway=WS_A)
        await c.connect()
        await _notify(user)
        await _notify(user, publish=False)  # position 2 exists, its push is lost
        await _notify(user)
        assert await c.wait_for(3)
        assert [i["pos"] for i in c.items] == [1, 2, 3]
        assert c.gaps_read == 1
        await c.close()

    run(scenario())


# --- О5.1 logout


def test_logout_closes_the_connections_of_that_session_with_1008_and_only_those(stand):
    user = stand.user()
    second = {"Cookie": new_session(stand, user)}

    async def scenario():
        first = client(user, gateway=WS_A)
        other = LiveClient(api=WEB, headers=second, origin=ORIGIN, gateway=WS_B)
        await first.connect()
        await other.connect()
        started = time.monotonic()
        assert httpx.post(f"{WEB}/v1/auth/logout", headers=auth(user)).status_code == 204
        for _ in range(100):
            if first.closed_with is not None:
                break
            await asyncio.sleep(0.05)
        assert first.closed_with == 1008
        assert time.monotonic() - started < 5
        assert other.connected and other.closed_with is None
        # a ticket made before the logout is no use after it
        await _notify(user)
        assert await other.wait_for(1)
        await other.close()
        await first.close()

    run(scenario())


def test_a_ticket_of_a_session_that_has_ended_is_refused(stand):
    user = stand.user()
    ticket = ticket_of(user)
    assert httpx.post(f"{WEB}/v1/auth/logout", headers=auth(user)).status_code == 204
    assert run(refused(f"{WS_A}/v1/ws?ticket={ticket}")) == 403


def test_logout_of_a_jwt_closes_its_connections_too(stand):
    user = stand.user()
    bearer = {"Authorization": "Bearer " + tokens.issue(user)[0]}

    async def scenario():
        c = LiveClient(api=WEB, headers=bearer, origin=ORIGIN, gateway=WS_A)
        await c.connect()
        assert httpx.post(f"{WEB}/v1/auth/logout", headers=bearer).status_code == 204
        for _ in range(100):
            if c.closed_with is not None:
                break
            await asyncio.sleep(0.05)
        assert c.closed_with == 1008
        await c.close()

    run(scenario())


def test_logging_in_again_ends_the_old_session_and_closes_its_connections(stand):
    import argon2

    user = stand.user(password_hash=argon2.PasswordHasher().hash("a-long-test-password"))

    async def scenario():
        c = client(user, gateway=WS_A)
        await c.connect()
        # a login made with the cookie of the old session replaces it
        login = httpx.post(
            f"{WEB}/v1/auth/login", json={"login": user, "password": "a-long-test-password"}, headers=auth(user)
        )
        assert login.status_code == 200, login.text
        for _ in range(100):
            if c.closed_with is not None:
                break
            await asyncio.sleep(0.05)
        assert c.closed_with == 1008
        await c.close()

    run(scenario())
    stand.db.execute("DELETE FROM session WHERE user_id = %s", (user,))


# --- Д5.1, Д5.2 routes and presence


def test_presence_shows_connected_users_to_staff_only_and_a_route_ends_with_its_connections(stand):
    user, staff = stand.user(), stand.user(role="staff")

    async def scenario():
        c = client(user, gateway=WS_B)
        await c.connect()
        seen = get("/v1/presence", staff).json()["items"]
        assert [(p["user_id"], p["connections"], p["gateways"]) for p in seen if p["user_id"] == user] == [
            (user, 1, ["gateway-b"])
        ]
        assert_problem(get("/v1/presence", user), 403, "staff-only")
        await c.close()
        await asyncio.sleep(0.5)
        assert user not in [p["user_id"] for p in get("/v1/presence", staff).json()["items"]]

    run(scenario())


# --- Д5.6 a slow client


def _raw_connection(port: int, ticket: str, *, receive_buffer: int) -> socket.socket:
    """A client that completes the handshake and then never reads: its window stays almost closed."""
    sock = socket.socket()
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, receive_buffer)
    sock.connect(("localhost", port))
    key = base64.b64encode(os.urandom(16)).decode()
    sock.sendall(
        (
            f"GET /v1/ws?ticket={ticket} HTTP/1.1\r\nHost: localhost:{port}\r\nUpgrade: websocket\r\n"
            f"Connection: Upgrade\r\nSec-WebSocket-Key: {key}\r\nSec-WebSocket-Version: 13\r\nOrigin: {ORIGIN}\r\n\r\n"
        ).encode()
    )
    head = b""
    while b"\r\n\r\n" not in head:
        head += sock.recv(1)
    assert b" 101 " in head.split(b"\r\n")[0]
    return sock


def _metric(base: str, name: str) -> float:
    for line in httpx.get(f"{base}/metrics").text.splitlines():
        if line.startswith(name + " "):
            return float(line.split()[1])
    raise AssertionError(name)


def test_a_connection_that_does_not_read_is_closed_with_1013_and_its_buffer_stays_bounded(stand):
    user = stand.user()
    slow = _raw_connection(8091, ticket_of(user), receive_buffer=2048)
    before = _metric(GATEWAY_A, "gateway_closed_slow_total")
    limit = int(os.environ.get("WS_BUFFER", "64"))
    try:
        big = "x" * 60_000
        for n in range(1, 301):
            notify(user, payload={"n": n, "pad": big}, publish=True)
            if _metric(GATEWAY_A, "gateway_closed_slow_total") > before:
                break
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline and _metric(GATEWAY_A, "gateway_closed_slow_total") == before:
            time.sleep(0.5)
        assert _metric(GATEWAY_A, "gateway_closed_slow_total") == before + 1
        assert _metric(GATEWAY_A, "gateway_queue_depth_max") <= limit
    finally:
        slow.close()

    async def scenario():
        c = client(user, gateway=WS_A)
        await c.connect()  # the one that was too slow reads what it missed from the feed
        head = int(get("/v1/me/notifications/head", user).json()["head"])
        assert await c.wait_for(head) and c.applied == head
        assert [i["pos"] for i in c.items] == list(range(head - 49, head + 1))  # a new client shows the newest page
        await c.close()

    run(scenario())


# --- Д5.3 Server-Sent Events


def test_the_same_notifications_come_over_server_sent_events_and_resume_from_last_event_id(stand):
    user = stand.user()

    async def read_events(ticket: str, headers: dict, count: int) -> list[dict]:
        events: list[dict] = []
        async with httpx.AsyncClient(timeout=20) as http:
            async with http.stream("GET", f"{WEB}/v1/sse", params={"ticket": ticket}, headers=headers) as response:
                assert response.status_code == 200
                assert response.headers["content-type"].startswith("text/event-stream")
                current: dict = {}
                async for line in response.aiter_lines():
                    if not line:
                        if current:
                            events.append(current)
                            current = {}
                        if len([e for e in events if e.get("event") == "notification"]) >= count:
                            break
                        continue
                    name, _, value = line.partition(": ")
                    current[name] = value
        return events

    async def scenario():
        first = asyncio.create_task(read_events(ticket_of(user), {"Origin": ORIGIN}, 2))
        await asyncio.sleep(1.5)
        await _notify(user, payload={"n": 1})
        await _notify(user, payload={"n": 2})
        got = await first
        notes = [e for e in got if e.get("event") == "notification"]
        assert [e["id"] for e in notes] == ["1", "2"]
        assert json.loads(notes[1]["data"])["payload"] == {"n": 2}
        # the connection went away; two more happened; the browser comes back with Last-Event-ID
        await _notify(user, payload={"n": 3}, publish=False)
        await _notify(user, payload={"n": 4}, publish=False)
        again = await read_events(ticket_of(user), {"Origin": ORIGIN, "Last-Event-ID": "2"}, 2)
        assert [e["id"] for e in again if e.get("event") == "notification"] == ["3", "4"]

    run(scenario())
    refused_origin = httpx.get(f"{WEB}/v1/sse", params={"ticket": "x"}, headers={"Origin": "http://evil.example"})
    assert refused_origin.status_code == 403
    assert httpx.get(f"{WEB}/v1/sse", params={"ticket": "x"}).status_code == 403


# --- the access to the feed is by the identity of the request


def test_the_user_of_a_notification_is_never_taken_from_the_request(stand):
    user, other = stand.user(), stand.user()
    notify(other, publish=False)
    response = httpx.get(f"{APP_A}/v1/me/notifications", params={"user_id": other}, headers=auth(user))
    assert response.json()["items"] == []
    assert SESSIONS[user] != SESSIONS[other]
