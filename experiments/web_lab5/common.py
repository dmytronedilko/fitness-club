"""Shared helpers of the Web lab 5 experiments: users with a live channel, the gateways, timing of the pushes.

Like in the earlier labs an experiment works only with users whose ids start with `x-` and removes them with
everything they produced. It recreates the processes it changes (gateway-a, gateway-b, router, app-a, app-b)
and puts them back on defaults at the end. Clocks: the experiment, the database and the containers share the
clock of one machine, so a time taken when a notification is committed and a time taken when the client reads it
can be subtracted.
"""

import asyncio
import hashlib
import secrets
import sys
import time
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import httpx
import psycopg
from psycopg.rows import dict_row

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "backend"))
from web_lab2.common import SESSIONS, percentile  # noqa: E402
from web_lab4.common import (  # noqa: E402
    COMPOSE,
    DB,
    REPO,
    WEB,
    Data4,
    auth,
    environment,
    logs,
    sh,
    wait_ready,
    write_csv,
    write_json,
)

from fitclub.realtime import feed  # noqa: E402
from fitclub.realtime.reference_client import LiveClient  # noqa: E402

__all__ = [
    "COMPOSE",
    "DB",
    "GATEWAY_A",
    "GATEWAY_B",
    "ORIGIN",
    "REPO",
    "WEB",
    "WS_A",
    "WS_B",
    "Data5",
    "LiveClient",
    "SseClient",
    "TimedClient",
    "auth",
    "client",
    "docker_memory_mib",
    "environment",
    "experiment",
    "gateway_metrics",
    "gateways",
    "latencies_ms",
    "logs",
    "notify",
    "percentile",
    "raw_connect",
    "refused_after_logout",
    "restart_apps",
    "sh",
    "staff_headers",
    "ticket_for",
    "wait_ready",
    "write_csv",
    "write_json",
]

RESULTS = REPO / "results" / "web-lab5"
ORIGIN = "http://localhost:8081"
GATEWAY_A, GATEWAY_B = "http://localhost:8091", "http://localhost:8092"
WS_A, WS_B = "ws://localhost:8091", "ws://localhost:8092"
DEFAULTS = {
    "WS_BUFFER": "64",
    "WS_HEARTBEAT_S": "15",
    "WS_PING_TIMEOUT_S": "10",
    "DELIVERY": "fanout",
    "ROUTE_LEASE_S": "6",
    "ROUTE_REMOVAL": "lease",
    "NOTIFICATION_RETENTION_S": "604800",
}


class Data5(Data4):
    """Throw-away data of lab 5: ordinary users and staff, all with a cookie session."""

    def staff(self) -> str:
        self.n += 1
        user_id = f"{self.tag}-s{self.n}"
        self.db.execute("INSERT INTO app_user VALUES (%s, %s, 'Дослід-персонал', '-', 'staff')", (user_id, user_id))
        SESSIONS[user_id] = secrets.token_urlsafe(32)
        self.db.execute(
            "INSERT INTO session (token_hash, user_id, expires_at) VALUES (%s, %s, now() + interval '6 hours')",
            (hashlib.sha256(SESSIONS[user_id].encode()).hexdigest(), user_id),
        )
        return user_id


@contextmanager
def experiment(name: str) -> Iterator[tuple[Data5, Path, dict[str, Any]]]:
    out = RESULTS / name
    out.mkdir(parents=True, exist_ok=True)
    data = Data5()
    try:
        yield data, out, environment()
    finally:
        data.close()


class TimedClient(LiveClient):
    """The reference client that remembers when each position was applied (seconds, time.time())."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self.arrived: dict[int, float] = {}
        self.connects = 0

    async def open(self, *, ticket: str | None = None) -> None:
        await super().open(ticket=ticket)
        self.connects += 1

    def _apply(self, item: dict[str, Any]) -> None:
        before = self.applied
        super()._apply(item)
        if self.applied > before:
            self.arrived.setdefault(item["pos"], time.time())


def client(user: str, **fields: Any) -> TimedClient:
    return TimedClient(api=WEB, headers=auth(user), origin=ORIGIN, **fields)


async def _insert(user: str, kind: str, payload: dict[str, Any]) -> tuple[int, float]:
    async with await psycopg.AsyncConnection.connect(DB, row_factory=dict_row) as conn:
        async with conn.transaction():
            pos = await feed.append(conn, user, kind, payload, str(uuid.uuid4()))
    return pos, time.time()


async def notify(
    user: str, count: int = 1, *, rate: float = 0, kind: str = "seat.offered", pad: int = 0
) -> dict[int, float]:
    """Commit `count` notifications for the user, one transaction each. Returns {position: commit time}."""
    committed: dict[int, float] = {}
    for n in range(count):
        pos, at = await _insert(user, kind, {"n": n + 1, **({"pad": "x" * pad} if pad else {})})
        committed[pos] = at
        if rate:
            await asyncio.sleep(1 / rate)
    return committed


def gateway_metrics(base: str) -> dict[str, float]:
    values: dict[str, float] = {}
    for line in httpx.get(f"{base}/metrics", timeout=5).text.splitlines():
        name, _, value = line.partition(" ")
        if name.startswith("gateway_"):
            values[name] = float(value)
    return values


def docker_memory_mib(service: str) -> float:
    """What `docker stats` says the container of the service uses now (MiB)."""
    raw = sh("docker", "stats", "--no-stream", "--format", "{{.MemUsage}}", f"fitclub-{service}-1")
    out = raw.split("/")[0].strip()
    number = float(out.rstrip("MiBGKkb"))
    return number * (1024 if out.endswith("GiB") else 1 / 1024 if out.endswith("KiB") else 1)


def gateways(data: Data5, *, restart: bool = True, extra: tuple[str, ...] = ("router",), **settings: object) -> None:
    """Recreate gateway-a, gateway-b and the router with the defaults plus the settings, and wait until each
    gateway really delivers: a probe user is connected to it and sent a notification until it arrives."""
    env = {**DEFAULTS, **{key: str(value) for key, value in settings.items()}}
    if restart:
        up = ("--profile", "rt", "up", "-d", "--no-deps", "--force-recreate", "gateway-a", "gateway-b", *extra)
        sh(*COMPOSE, *up, env=env)
    wait_ready(GATEWAY_A, GATEWAY_B)
    probe_user = data.users(1)[0]

    async def probe(ws: str) -> None:
        c = client(probe_user, gateway=ws)
        await c.connect()
        try:
            deadline = time.monotonic() + 60
            target = c.applied + 1
            while time.monotonic() < deadline:
                await notify(probe_user)
                if await c.wait_for(target, 3):
                    return
            raise RuntimeError(f"{ws} does not deliver")
        finally:
            await c.close()

    for ws in (WS_A, WS_B):
        asyncio.run(probe(ws))

    async def through_nginx() -> None:
        # nginx resolves the names of the gateways every few seconds: wait until six connections in a row get in
        deadline = time.monotonic() + 40
        good = 0
        while good < 6:
            c = client(probe_user)
            try:
                await c.open()
                good += 1
            except Exception:  # noqa: BLE001 - any refusal means nginx does not see the gateways yet
                good = 0
                if time.monotonic() > deadline:
                    raise
                await asyncio.sleep(1)
            finally:
                await c.close()

    asyncio.run(through_nginx())


def staff_headers(data: Data5) -> dict[str, str]:
    return auth(data.staff())


class SseClient:
    """A reader of GET /v1/sse (Д5.3): remembers when each id arrived; reconnects with Last-Event-ID on request."""

    def __init__(self, user: str) -> None:
        self.user = user
        self.arrived: dict[int, float] = {}
        self.last_id: int | None = None
        self._task: asyncio.Task | None = None
        self.started = asyncio.Event()
        self.closed_event: dict[str, Any] | None = None

    async def _ticket(self, http: httpx.AsyncClient) -> str:
        response = await http.post("/v1/ws-tickets", headers={**auth(self.user), "Origin": ORIGIN})
        response.raise_for_status()
        return response.json()["ticket"]

    async def _run(self) -> None:
        async with httpx.AsyncClient(base_url=WEB, timeout=None) as http:
            headers = {"Origin": ORIGIN}
            if self.last_id is not None:
                headers["Last-Event-ID"] = str(self.last_id)
            ticket = await self._ticket(http)
            async with http.stream("GET", "/v1/sse", params={"ticket": ticket}, headers=headers) as response:
                response.raise_for_status()
                event: dict[str, str] = {}
                async for line in response.aiter_lines():
                    if line.startswith("event: hello"):
                        self.started.set()
                    if line == "":
                        if event.get("event") == "notification":
                            pos = int(event["id"])
                            self.arrived.setdefault(pos, time.time())
                            self.last_id = pos
                        elif event.get("event") == "close":
                            self.closed_event = event
                        event = {}
                        continue
                    name, _, value = line.partition(": ")
                    event[name] = value

    async def start(self) -> None:
        self.started.clear()
        self._task = asyncio.create_task(self._run())
        await asyncio.wait_for(self.started.wait(), 10)

    async def stop(self) -> None:
        if self._task is not None:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError, httpx.HTTPError:
                pass

    async def wait_for(self, pos: int, seconds: float = 20) -> bool:
        deadline = time.monotonic() + seconds
        while time.monotonic() < deadline:
            if self.last_id is not None and self.last_id >= pos:
                return True
            await asyncio.sleep(0.05)
        return False


def latencies_ms(arrived: dict[int, float], committed: dict[int, float]) -> list[float]:
    return [(arrived[pos] - committed[pos]) * 1000 for pos in committed if pos in arrived]


def raw_connect(port: int, ticket: str, *, receive_buffer: int = 2048):
    """A client that completes the handshake and then never reads: its receive window stays almost closed."""
    import base64
    import os
    import socket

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
    if b" 101 " not in head.split(b"\r\n")[0]:
        raise RuntimeError(head.decode(errors="replace"))
    return sock


async def ticket_for(user: str) -> str:
    async with httpx.AsyncClient(base_url=WEB, headers=auth(user), timeout=10) as http:
        response = await http.post("/v1/ws-tickets", headers={"Origin": ORIGIN})
        response.raise_for_status()
        return response.json()["ticket"]


async def refused_after_logout(users: list[str]) -> dict[str, int]:
    """Ask for a ticket, log out, then try to connect with the ticket: it must be refused (HTTP 403)."""
    import websockets

    refused = 0
    for user in users:
        ticket = await ticket_for(user)
        async with httpx.AsyncClient(base_url=WEB, timeout=10) as http:
            assert (await http.post("/v1/auth/logout", headers=auth(user))).status_code == 204
        try:
            socket_ = await websockets.connect(f"{WS_A}/v1/ws?ticket={ticket}", origin=ORIGIN)
            await socket_.close()
        except websockets.exceptions.InvalidStatus as error:
            refused += error.response.status_code == 403
    return {"asked": len(users), "refused": refused}


def restart_apps(**settings: object) -> None:
    """Recreate app-a and app-b with the given settings (lab 2 helper) and wait until both are ready."""
    from web_lab2.common import restart

    restart(**settings)
