"""Connections of one gateway and how a notification reaches them (Web lab 5, О5.1, О5.2, Д5.6).

A connection belongs to one user and to one session (`session_ref`): logging out names the session, and every
connection that carries it is closed with 1008. A notification is put into the bounded queue of each
connection of its user; the connection's own task sends it. The queue is the only buffer: when a client reads
slower than notifications come and the queue is full, the connection is closed with 1013 ("try again later")
instead of growing memory without limit, and the client reads what it missed from the feed (О5.3).
"""

import asyncio
import json
import time
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

from ..platform import config

CLOSE_POLICY = 1008  # the session ended, the ticket or the origin is not acceptable
CLOSE_SLOW = 1013  # the client does not keep up
CLOSE_RESTART = 1012  # the gateway is going down (graceful shutdown, lab 6)


@dataclass(eq=False)
class Connection:
    user_id: str
    session_ref: str
    valid_until: datetime
    kind: str = "ws"  # ws | sse
    queue: asyncio.Queue[str] = field(default_factory=lambda: asyncio.Queue(maxsize=config.WS_BUFFER))
    closed: asyncio.Event = field(default_factory=asyncio.Event)
    close_code: int | None = None
    close_reason: str = ""
    opened_at: float = field(default_factory=time.monotonic)
    sent: int = 0
    max_depth: int = 0

    def push(self, frame: str) -> bool:
        """Queue a frame without waiting. A full queue closes the connection: there is no unbounded buffer."""
        if self.closed.is_set():
            return False
        try:
            self.queue.put_nowait(frame)
        except asyncio.QueueFull:
            self.close(CLOSE_SLOW, "too slow")
            return False
        self.max_depth = max(self.max_depth, self.queue.qsize())
        return True

    def close(self, code: int, reason: str) -> None:
        if self.close_code is None:
            self.close_code, self.close_reason = code, reason
            self.closed.set()


class Hub:
    def __init__(self) -> None:
        self.by_user: dict[str, set[Connection]] = defaultdict(set)
        self.counters = {
            "events_received": 0,  # notification.created read from the broker by this gateway
            "frames_queued": 0,  # frames put into queues of connections
            "closed_slow": 0,
            "closed_session": 0,
            "session_signals": 0,
            "opened": 0,
            "refused": 0,
        }
        self.max_depth_seen = 0

    def add(self, conn: Connection) -> None:
        self.by_user[conn.user_id].add(conn)
        self.counters["opened"] += 1

    def remove(self, conn: Connection) -> None:
        peers = self.by_user.get(conn.user_id)
        if peers is None:
            return
        peers.discard(conn)
        if not peers:
            del self.by_user[conn.user_id]
        self.max_depth_seen = max(self.max_depth_seen, conn.max_depth)
        if conn.close_code == CLOSE_SLOW:
            self.counters["closed_slow"] += 1

    def count(self) -> int:
        return sum(len(peers) for peers in self.by_user.values())

    def users(self) -> dict[str, int]:
        return {user: len(peers) for user, peers in self.by_user.items()}

    def deliver(self, user_id: str, frame: str) -> int:
        """Queue the frame for every connection of the user on this gateway. Returns how many took it."""
        queued = 0
        for conn in list(self.by_user.get(user_id, ())):
            if conn.push(frame):
                queued += 1
        self.counters["frames_queued"] += queued
        return queued

    def end_session(self, session_ref: str) -> int:
        """Close every connection of the session with 1008. The signal names the session, not the user."""
        self.counters["session_signals"] += 1
        closed = 0
        for peers in list(self.by_user.values()):
            for conn in list(peers):
                if conn.session_ref == session_ref:
                    conn.close(CLOSE_POLICY, "session ended")
                    closed += 1
        self.counters["closed_session"] += closed
        return closed

    def close_all(self, code: int, reason: str) -> None:
        for peers in list(self.by_user.values()):
            for conn in list(peers):
                conn.close(code, reason)

    async def close_gradually(self, code: int, reason: str, over_s: float, step_s: float = 0.25) -> int:
        """Close every connection with `code`, a slice every `step_s`, spread over `over_s` seconds.

        All clients get the same code, but they do not all reconnect in the same moment (a herd that would
        fall on the other gateway). Returns the number of connections that were closed.
        """
        conns = [conn for peers in list(self.by_user.values()) for conn in list(peers)]
        slices = max(1, round(over_s / step_s))
        size = -(-len(conns) // slices) or 1
        for start in range(0, len(conns), size):
            for conn in conns[start : start + size]:
                conn.close(code, reason)
            await asyncio.sleep(step_s)
        return len(conns)

    def count_open(self) -> int:
        return sum(len(peers) for peers in self.by_user.values())

    def depth_now(self) -> int:
        return max((c.queue.qsize() for peers in self.by_user.values() for c in peers), default=0)


def notification_frame(data: dict[str, Any]) -> str:
    return json.dumps(
        {
            "type": "notification",
            "pos": data["pos"],
            "kind": data["kind"],
            "payload": data["payload"],
            "created_at": data["created_at"],
        },
        ensure_ascii=False,
    )
