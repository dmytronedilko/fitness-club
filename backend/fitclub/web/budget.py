"""Time budget of one request and the answer when resources run out (Web lab 2, Д2.6)."""

import asyncio
from collections.abc import Callable, Coroutine
from typing import Any

import psycopg
from fastapi import FastAPI, Request, Response
from fastapi.routing import APIRoute
from psycopg_pool import PoolTimeout

from ..platform import config
from ..platform.jsonlog import log
from ..platform.problems import Problem


def _unavailable(slug: str, title: str) -> Problem:
    return Problem(503, slug, title, "Repeat the request later, with the same Idempotency-Key", {"Retry-After": "1"})


class BudgetRoute(APIRoute):
    """A route whose whole handling, waiting for a connection included, fits into REQUEST_BUDGET_S."""

    def get_route_handler(self) -> Callable[[Request], Coroutine[Any, Any, Response]]:
        handler = super().get_route_handler()

        async def limited(request: Request) -> Response:
            budget = asyncio.timeout(config.REQUEST_BUDGET_S)
            try:
                async with budget:
                    return await handler(request)
            except TimeoutError:
                if not budget.expired():
                    raise
                raise _unavailable("request-timeout", "The request did not fit into its time budget") from None

        return limited


def classify(error: psycopg.OperationalError) -> Problem:
    if isinstance(error, PoolTimeout):
        return _unavailable("pool-exhausted", "No database connection became free in time")
    if isinstance(error, psycopg.errors.QueryCanceled | psycopg.errors.LockNotAvailable):
        return _unavailable("database-timeout", "The database did not answer in time")
    return _unavailable("database-unavailable", "The database is unavailable")


def install(app: FastAPI) -> None:
    @app.exception_handler(psycopg.OperationalError)
    async def on_operational(request: Request, error: psycopg.OperationalError) -> Response:
        problem = classify(error)
        log("request.unavailable", reason=problem.slug, error=type(error).__name__)
        return problem.response(request.url.path)
