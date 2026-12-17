"""Service routes. Web roles (api, gateway): /health, /ready, /metrics (Prometheus text).
DPC role (compute): /health, /metrics (JSON), /metrics/prom."""

from fastapi import APIRouter
from fastapi.responses import JSONResponse, PlainTextResponse

from . import config, db, lifecycle, metrics

PROMETHEUS_MEDIA_TYPE = "text/plain; version=0.0.4"


async def health() -> dict[str, str]:
    """Liveness: the process answers. No database call, so it stays fast under load."""
    return {"status": "ok", "instance": config.INSTANCE}


async def ready() -> JSONResponse:
    """Readiness: this instance may receive requests (database reachable, not shutting down)."""
    if lifecycle.is_draining():
        return JSONResponse({"status": "draining"}, status_code=503, headers={"Retry-After": "1"})
    if not await db.ping():
        return JSONResponse({"status": "database unavailable"}, status_code=503, headers={"Retry-After": "1"})
    return JSONResponse({"status": "ready", "instance": config.INSTANCE})


async def metrics_text() -> PlainTextResponse:
    return PlainTextResponse(metrics.prometheus(), media_type=PROMETHEUS_MEDIA_TYPE)


async def metrics_json() -> dict[str, object]:
    return metrics.snapshot()


def web_router() -> APIRouter:
    router = APIRouter()
    router.add_api_route("/health", health, methods=["GET"])
    router.add_api_route("/ready", ready, methods=["GET"])
    router.add_api_route("/metrics", metrics_text, methods=["GET"])
    return router


def dpc_router() -> APIRouter:
    router = APIRouter()
    router.add_api_route("/health", health, methods=["GET"])
    router.add_api_route("/metrics", metrics_json, methods=["GET"])
    router.add_api_route("/metrics/prom", metrics_text, methods=["GET"])
    return router
