"""A small client of the live channel in Python (Web lab 5, О5.2, О5.3): the reference of the rules the browser follows.

It is used by the stand tests and by the experiments; the browser client (frontend/src/lib/live.ts) follows the same
rules, which is what its own tests check. The rules:

1. Subscribe first: open the connection with a ticket and only collect what comes (the buffer).
2. Read the head of the feed, then the history after the last applied position up to the head.
3. Apply the buffer: a frame with a position not above the last applied one is a repeat and is dropped.
4. From then on a frame is applied only if its position is exactly one above the last applied one. A larger
   position means that something was missed: the gap is read from the feed, it is never "filled" by guessing.
5. After a disconnect repeat from step 1 with the last applied position. If the server answers 410 (the history
   after that position is not kept any more), read the current state without a cursor and continue from its head.
"""

import asyncio
import contextlib
import json
from dataclasses import dataclass, field
from typing import Any

import httpx
import websockets
from websockets.asyncio.client import ClientConnection


@dataclass
class LiveClient:
    api: str  # base URL of nginx (http://localhost:8080)
    headers: dict[str, str]  # how the user authenticates: Cookie or Authorization
    origin: str = "http://localhost:8081"
    gateway: str | None = None  # connect to this gateway directly (ws://localhost:8091) instead of through nginx
    applied: int = 0
    items: list[dict[str, Any]] = field(default_factory=list)
    frames_seen: int = 0
    repeats_dropped: int = 0
    gaps_read: int = 0
    resets: int = 0
    closed_with: int | None = None
    hello: dict[str, Any] | None = None
    _buffer: list[dict[str, Any]] = field(default_factory=list)
    _live: bool = False
    _socket: ClientConnection | None = None
    _reader: asyncio.Task | None = None
    _http: httpx.AsyncClient | None = None
    _arrived: asyncio.Event = field(default_factory=asyncio.Event)

    # --- HTTP

    def http(self) -> httpx.AsyncClient:
        if self._http is None:
            self._http = httpx.AsyncClient(base_url=self.api, headers=self.headers, timeout=10)
        return self._http

    async def ticket(self) -> str:
        response = await self.http().post("/v1/ws-tickets", headers={"Origin": self.origin})
        response.raise_for_status()
        return response.json()["ticket"]

    # --- connection

    def url(self, ticket: str) -> str:
        base = self.gateway or self.api.replace("http", "ws", 1)
        return f"{base}/v1/ws?ticket={ticket}"

    async def open(self, *, ticket: str | None = None) -> None:
        """Step 1: connect and start collecting frames into the buffer."""
        ticket = ticket or await self.ticket()
        self._buffer, self._live, self.closed_with = [], False, None
        self._socket = await websockets.connect(
            self.url(ticket), origin=self.origin, ping_interval=None, max_size=2**22
        )
        self.hello = json.loads(await self._socket.recv())
        self._reader = asyncio.create_task(self._read())

    async def _read(self) -> None:
        assert self._socket is not None
        try:
            async for raw in self._socket:
                frame = json.loads(raw)
                if frame.get("type") != "notification":
                    continue
                self.frames_seen += 1
                if self._live:
                    await self._apply_live(frame)
                else:
                    self._buffer.append(frame)
                self._arrived.set()
        except websockets.ConnectionClosed:
            pass
        finally:
            if self._socket is not None and self._socket.close_code is not None:
                self.closed_with = self._socket.close_code
            self._arrived.set()

    async def close(self) -> None:
        if self._socket is not None:
            with contextlib.suppress(Exception):
                await self._socket.close()
        if self._reader is not None:
            self._reader.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await self._reader
        if self._http is not None:
            await self._http.aclose()
            self._http = None

    @property
    def connected(self) -> bool:
        return self._socket is not None and self._socket.close_code is None

    # --- the rules

    async def sync(self) -> None:
        """Steps 2 and 3: head, history up to it, then the buffer. Afterwards frames are applied as they come."""
        head = (await self.http().get("/v1/me/notifications/head")).json()["head"]
        await self._read_history(head)
        # no await between the empty buffer and `_live = True`: nothing can slip in between
        while self._buffer:
            frame = self._buffer.pop(0)
            await self._apply_live(frame)
        self._live = True

    async def _initial(self) -> None:
        """A client with no state shows the newest page and continues from its head."""
        page = (await self.http().get("/v1/me/notifications", params={"limit": 50})).json()
        for item in page["items"]:
            self._apply(item)
        self.applied = max(self.applied, page["head"])

    async def _read_history(self, head: int) -> None:
        if self.applied == 0 and not self.items and head > 0:
            await self._initial()
            return
        while self.applied < head:
            response = await self.http().get("/v1/me/notifications", params={"after": self.applied, "limit": 50})
            if response.status_code == 410:
                await self._reset()
                return
            response.raise_for_status()
            page = response.json()
            for item in page["items"]:
                self._apply(item)
            if not page["items"] or not page["has_more"]:
                return

    async def _reset(self) -> None:
        """The cursor is too old: take the current state and continue from its head."""
        page = (await self.http().get("/v1/me/notifications", params={"limit": 50})).json()
        self.resets += 1
        self.items = []
        self.applied = 0
        for item in page["items"]:
            self._apply(item)
        self.applied = page["head"]

    def _apply(self, item: dict[str, Any]) -> None:
        if item["pos"] <= self.applied:
            self.repeats_dropped += 1
            return
        self.applied = item["pos"]
        self.items.append(item)

    async def _apply_live(self, frame: dict[str, Any]) -> None:
        if frame["pos"] <= self.applied:
            self.repeats_dropped += 1
        elif frame["pos"] == self.applied + 1:
            self._apply(frame)
        else:
            self.gaps_read += 1
            await self._read_history(frame["pos"])
            if frame["pos"] > self.applied:
                self._apply(frame)

    async def connect(self) -> None:
        await self.open()
        await self.sync()

    async def reconnect(self) -> None:
        """Step 5."""
        if self._reader is not None:
            self._reader.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await self._reader
        await self.connect()

    async def wait_for(self, pos: int, seconds: float = 10.0) -> bool:
        """Wait until the position is applied (or the connection is closed)."""
        deadline = asyncio.get_running_loop().time() + seconds
        while self.applied < pos:
            left = deadline - asyncio.get_running_loop().time()
            if left <= 0 or (self.closed_with is not None and not self._buffer):
                break
            self._arrived.clear()
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self._arrived.wait(), min(left, 0.5))
        return self.applied >= pos
