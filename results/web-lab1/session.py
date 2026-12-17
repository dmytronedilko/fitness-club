#!/usr/bin/env python3
"""Lab 1 evidence: one real HTTP session against the stand, printed as a transcript.

    uv run --project backend python results/web-lab1/session.py > results/web-lab1/session.txt

Needs the profile `core` with demo data and no enrollments for class-one; removes its own
enrollments at the end, so it can be repeated.
"""

import json
import os

import httpx
import psycopg

WEB = os.environ.get("WEB_URL", "http://localhost:8080")
DB = os.environ.get("STACK_DATABASE_URL", "postgresql://app:app@localhost:5432/app")
created: list[str] = []


def step(title: str, method: str, path: str, user: str | None = "u-visitor1", **kwargs) -> httpx.Response:
    headers = {"X-User-Id": user} if user else {}
    response = httpx.request(method, WEB + path, headers=headers | kwargs.pop("headers", {}), timeout=30, **kwargs)
    print(f"### {title}")
    print(f"> {method} {path}" + (f"   X-User-Id: {user}" if user else ""))
    if "json" in kwargs:
        print(f"> {json.dumps(kwargs['json'], ensure_ascii=False)}")
    if "content" in kwargs:
        print(f"> {kwargs['content'].decode()}")
    print(f"< {response.status_code} {response.reason_phrase}")
    for name in ("location", "allow", "content-type", "x-request-id", "x-instance"):
        if name in response.headers:
            print(f"< {name}: {response.headers[name]}")
    print(f"< {json.dumps(response.json(), ensure_ascii=False)}\n")
    if response.status_code == 201:
        created.append(response.json()["id"])
    return response


json_body = {"Content-Type": "application/json"}
try:
    step("Останнє місце: 201 і Location", "POST", "/v1/enrollments", json={"class_id": "class-one"})
    step("Місць немає: 409", "POST", "/v1/enrollments", "u-visitor2", json={"class_id": "class-one"})
    step("Стати в чергу: 201, waiting", "POST", "/v1/enrollments", "u-visitor2",
         json={"class_id": "class-one", "on_full": "waitlist"})
    step("Повторний запис того самого користувача: 409", "POST", "/v1/enrollments", json={"class_id": "class-one"})
    step("Тренування немає: 404", "POST", "/v1/enrollments", json={"class_id": "no-such-class"})
    step("Пошкоджений JSON: 400", "POST", "/v1/enrollments", content=b'{"class_id": ', headers=json_body)
    step("Власник у тілі: 422", "POST", "/v1/enrollments", json={"class_id": "class-yoga", "user_id": "u-visitor2"})
    step("Без X-User-Id: 401", "GET", "/v1/enrollments", None)
    step("Чужий запис: 404", "GET", f"/v1/enrollments/{created[0]}", "u-visitor2")
    step("Другий запис для списку: 201", "POST", "/v1/enrollments", json={"class_id": "class-yoga"})
    page = step("Список, сторінка 1", "GET", "/v1/enrollments?limit=1").json()
    step("Список, сторінка 2 (остання)", "GET", f"/v1/enrollments?limit=1&cursor={page['next_cursor']}")
    step("Пошкоджений курсор: 400", "GET", "/v1/enrollments?cursor=garbage")
    step("Метод, якого ресурс не має: 405 і Allow (RFC 9110, 15.5.6)", "PUT", "/v1/enrollments")
finally:
    with psycopg.connect(DB) as conn:
        for (class_id, status) in conn.execute(
            "DELETE FROM enrollment WHERE id = ANY(%s) RETURNING class_id, status", (created,)
        ).fetchall():
            if status == "enrolled":
                conn.execute("UPDATE gym_class SET enrolled = enrolled - 1 WHERE id = %s", (class_id,))
