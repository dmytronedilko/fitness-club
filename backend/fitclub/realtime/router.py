"""Notification router (ROLE=router). Foundation: the process life cycle only."""

import asyncio


async def main(stop: asyncio.Event) -> None:
    await stop.wait()
