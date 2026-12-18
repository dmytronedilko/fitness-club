"""Entry point of the one image: `python -m fitclub.main`, the process is chosen by ROLE."""

import os
import shlex
import socket
import sys
from collections.abc import Callable

import uvicorn
from fastapi import FastAPI

from .platform import config
from .platform.jsonlog import log


def _api() -> FastAPI:
    from .web.app import create_app

    return create_app()


def _compute() -> FastAPI:
    from .compute.app import create_app

    return create_app()


def _serve_compute() -> None:
    from .platform.draining import DrainingServer

    app = _compute()
    server_config = uvicorn.Config(app, host="0.0.0.0", port=config.PORT, access_log=False)
    DrainingServer(server_config, idle=app.state.turnstile.engine.idle).run()


def _serve_api() -> None:
    from .platform import metrics
    from .platform.draining import DrainingServer

    server_config = uvicorn.Config(
        _api(),
        host="0.0.0.0",
        port=config.PORT,
        access_log=False,
        timeout_graceful_shutdown=int(config.SHUTDOWN_TIMEOUT_S),
    )
    DrainingServer(server_config, idle=lambda: metrics.in_flight_count() == 0, name="api").run()


def _serve_gateway() -> None:
    from .platform.draining import DrainingServer
    from .realtime import gateway
    from .realtime.hub import CLOSE_RESTART

    async def close_connections() -> None:
        closed = await gateway.hub.close_gradually(CLOSE_RESTART, "gateway restarts", config.DRAIN_CLOSE_S)
        log("gateway.closed_on_drain", connections=closed, code=CLOSE_RESTART)

    # protocol-level pings keep the connection alive through nginx and find a peer that has gone (Д5.5)
    beat = config.WS_HEARTBEAT_S or None
    server_config = uvicorn.Config(
        gateway.create_app(),
        host="0.0.0.0",
        port=config.PORT,
        access_log=False,
        ws_ping_interval=beat,
        ws_ping_timeout=config.WS_PING_TIMEOUT_S if beat else None,
        timeout_graceful_shutdown=int(config.SHUTDOWN_TIMEOUT_S),
    )
    DrainingServer(
        server_config, idle=lambda: gateway.hub.count_open() == 0, name="gateway", on_drain=close_connections
    ).run()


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
    if os.environ.get("RAY_NODE_IP_FROM_HOSTNAME") == "1" and not any(a.startswith("--node-ip-address") for a in args):
        # Swarm: a container has an overlay address and a gateway address; Ray picks the gateway one, where no other
        # node can connect. The hostname resolves to the overlay address.
        args.append(f"--node-ip-address={socket.gethostbyname(socket.gethostname())}")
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
    elif role == "api":
        _serve_api()
    elif role == "gateway":
        _serve_gateway()
    elif role in HTTP_ROLES:
        uvicorn.run(HTTP_ROLES[role](), host="0.0.0.0", port=config.PORT, access_log=False)
    elif role in PROCESS_ROLES:
        PROCESS_ROLES[role]()
    else:
        known = ", ".join(sorted(HTTP_ROLES | PROCESS_ROLES))
        sys.exit(f"unknown ROLE={role!r}; expected one of: {known}")


if __name__ == "__main__":
    main()
