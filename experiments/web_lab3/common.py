"""Shared helpers of the Web lab 3 experiments, on top of the helpers of lab 2."""

import sys
import time
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import argon2
import httpx

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from web_lab2.common import (  # noqa: E402
    APP_A,
    APP_B,
    REPO,
    SESSIONS,
    Data,
    auth,
    environment,
    sh,
    wait_ready,
    write_csv,
    write_json,
)

__all__ = [
    "APP_A", "APP_B", "PASSWORD", "REPO", "SESSIONS", "WEB", "Data", "auth", "environment", "experiment", "login",
    "make_user", "restart", "sh", "slug", "wait_ready", "write_csv", "write_json",
]  # fmt: skip

WEB = "http://localhost:8080"
RESULTS = REPO / "results" / "web-lab3"
PASSWORD = "experiment-password"
# light parameters keep the experiments short; the server verifies with the parameters of the hash
HASH = argon2.PasswordHasher(time_cost=1, memory_cost=8192, parallelism=1).hash(PASSWORD)

DEFAULTS = {"JWT_REVOCATION": "on", "JWT_TTL_S": "900"}


def restart(**settings: object) -> None:
    """Recreate app-a and app-b with the defaults plus the given settings and wait for both."""
    env = {**DEFAULTS, **{key: str(value) for key, value in settings.items()}}
    sh("docker", "compose", "--profile", "core", "up", "-d", "--no-deps", "--force-recreate", "app-a", "app-b", env=env)
    wait_ready(APP_A, APP_B)
    for _ in range(60):  # nginx follows the recreated containers within a few seconds
        try:
            if httpx.get(f"{WEB}/health", timeout=2).status_code == 200:
                return
        except httpx.HTTPError:
            pass
        time.sleep(0.5)
    raise RuntimeError("nginx does not reach the recreated instances")


def make_user(data: Data, role: str = "user") -> str:
    (user,) = data.users(1)
    data.db.execute("UPDATE app_user SET password_hash = %s, role = %s WHERE id = %s", (HASH, role, user))
    return user


def login(name: str, password: str = PASSWORD, base: str = APP_A, path: str = "login") -> httpx.Response:
    # a made-up client address: experiments do not share the per-address counter of failed logins
    headers = {"X-Forwarded-For": f"experiment-{uuid.uuid4().hex}"}
    return httpx.post(f"{base}/v1/auth/{path}", json={"login": name, "password": password}, headers=headers, timeout=15)


def slug(response: httpx.Response) -> str:
    if response.headers.get("content-type", "").startswith("application/problem+json"):
        return response.json()["type"].rsplit("/", 1)[-1]
    return ""


@contextmanager
def experiment(name: str) -> Iterator[tuple[Data, Path, dict[str, Any]]]:
    out = RESULTS / name
    out.mkdir(parents=True, exist_ok=True)
    data = Data()
    try:
        yield data, out, environment()
    finally:
        data.close()
