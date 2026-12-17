"""Controlled failures, one protocol for every process (see docs/faults.md).

`fault("after_commit_before_response")` is placed exactly where the failure must happen. With
FAULTS=on and the file /faults/<place> present the process removes the file, writes the log
line `fault.hit` and dies at once: no finally blocks, no graceful shutdown. Docker restarts it.

The file is taken by removing it, one atomic operation: of several processes that reach the
place together only one succeeds, the others go on.
"""

import json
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
    _tell_container(place)
    os._exit(1)


def _tell_container(place: str) -> None:
    """A Ray executor has its standard output in a file of the node, so `docker compose logs` would not show
    the hit. Say it also in the output of the container (the process 1). A process that already
    writes there (the output is the same pipe) says it once."""
    try:
        if os.getpid() == 1 or os.path.samestat(os.fstat(1), os.stat("/proc/1/fd/1")):
            return
        line = json.dumps({"event": "fault.hit", "place": place, "pid": os.getpid(), "instance": config.INSTANCE})
        with open("/proc/1/fd/1", "w", encoding="utf-8") as container:
            container.write(line + "\n")
    except OSError:
        pass
