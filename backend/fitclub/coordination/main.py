"""Seat allocator process (ROLE=coordinator): coordinator-a and coordinator-b. See allocator.py."""

import asyncio

from .allocator import Allocator


def run() -> None:
    asyncio.run(Allocator().run())
