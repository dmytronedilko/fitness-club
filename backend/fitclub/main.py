"""Entry point of the one image: `python -m fitclub.main`, the process is chosen by ROLE."""

import os
import shlex
import sys
from collections.abc import Callable

import uvicorn
from fastapi import FastAPI

from .platform import config


def _api() -> FastAPI:
    from .web.app import create_app

    return create_app()


def _compute() -> FastAPI:
    from .compute.app import create_app

    return create_app()


def _serve_compute() -> None:
    from .compute.server import DrainingServer

    app = _compute()
    server_config = uvicorn.Config(app, host="0.0.0.0", port=config.PORT, access_log=False)
    DrainingServer(server_config, idle=app.state.turnstile.engine.idle).run()


def _gateway() -> FastAPI:
    from .realtime.gateway import create_app

    return create_app()


def _publisher() -> None:
    from .jobs import background, publisher

    background.run(publisher.main)


def _worker() -> None:
    from .jobs import background, worker

    background.run(worker.main)


def _router() -> None:
    from .jobs import background
    from .realtime import router

    background.run(router.main)


def _coordinator() -> None:
    from .coordination.main import run

    run()


def _ray() -> None:
    args = shlex.split(os.environ.get("RAY_ARGS", ""))
    if not args:
        sys.exit("ROLE=ray needs RAY_ARGS, e.g. RAY_ARGS='--head --block'")
    os.execvp("ray", ["ray", "start", *args])


HTTP_ROLES: dict[str, Callable[[], FastAPI]] = {"api": _api, "compute": _compute, "gateway": _gateway}
PROCESS_ROLES: dict[str, Callable[[], None]] = {
    "publisher": _publisher,
    "worker": _worker,
    "router": _router,
    "coordinator": _coordinator,
    "ray": _ray,
}


def main(role: str | None = None) -> None:
    role = role or config.ROLE
    if role == "compute":
        _serve_compute()
    elif role == "gateway":
        # protocol-level pings keep the connection alive through nginx and find a peer that has gone (Д5.5)
        beat = config.WS_HEARTBEAT_S or None
        uvicorn.run(
            _gateway(),
            host="0.0.0.0",
            port=config.PORT,
            access_log=False,
            ws_ping_interval=beat,
            ws_ping_timeout=config.WS_PING_TIMEOUT_S if beat else None,
        )
    elif role in HTTP_ROLES:
        uvicorn.run(HTTP_ROLES[role](), host="0.0.0.0", port=config.PORT, access_log=False)
    elif role in PROCESS_ROLES:
        PROCESS_ROLES[role]()
    else:
        known = ", ".join(sorted(HTTP_ROLES | PROCESS_ROLES))
        sys.exit(f"unknown ROLE={role!r}; expected one of: {known}")


if __name__ == "__main__":
    main()
