"""Controlled failures, one protocol for every process (see docs/faults.md).

`fault("after_commit_before_response")` is placed exactly where the failure must happen. With
FAULTS=on and the file /faults/<place> present the process removes the file, writes the log
line `fault.hit` and dies at once: no finally blocks, no graceful shutdown. Docker restarts it.

The file is taken by removing it, one atomic operation: of several processes that reach the
place together only one succeeds, the others go on.
"""

import os
from pathlib import Path

from . import config
from .jsonlog import log


def fault(place: str) -> None:
    if not config.FAULTS:
        return
    try:
        (Path(config.FAULT_DIR) / place).unlink()
    except FileNotFoundError:
        return  # not armed, or another process took it first
    log("fault.hit", place=place)
    os._exit(1)
