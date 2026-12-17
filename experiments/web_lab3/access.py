"""О3.1 and О3.2: the same requests from four different callers, through both instances.

First the life of a session (made on app-a, used on app-b, ended on app-b, refused on app-a), then a
matrix: who asks for what and what the server answers. After every refused change the row is read
from the database again and compared with what it was.
"""

import uuid

import httpx
from common import APP_A, APP_B, WEB, auth, experiment, login, make_user, slug, write_csv, write_json


def call(method: str, path: str, headers: dict, body=None, base: str = WEB) -> httpx.Response:
    return httpx.request(method, base + path, headers=headers, json=body, timeout=15)


def main() -> None:
    with experiment("access") as (data, out, env):
        owner, stranger = make_user(data), make_user(data)
        trainer = make_user(data, role="staff")
        class_id = data.gym_class(capacity=5)
        data.db.execute("UPDATE gym_class SET trainer_id = %s WHERE id = %s", (trainer, class_id))
        try:
            life = []

            def step(name: str, expected: int, response: httpx.Response) -> httpx.Response:
                life.append({"step": name, "expected": expected, "status": response.status_code, "type": slug(response)})
                return response

            signed = step("вхід через app-a", 200, login(owner, base=APP_A))
            session = {"Cookie": f"session={signed.cookies['session']}"}
            step("GET /v1/me через app-b", 200, call("GET", "/v1/me", session, base=APP_B))
            step("вихід через app-b", 204, call("POST", "/v1/auth/logout", session, base=APP_B))
            step("GET /v1/me через app-a тим самим cookie", 401, call("GET", "/v1/me", session, base=APP_A))
            step("GET /v1/me через app-b тим самим cookie", 401, call("GET", "/v1/me", session, base=APP_B))
            step("неправильний пароль", 401, login(owner, "not-the-password"))
            step("невідомий логін", 401, login(f"nobody-{uuid.uuid4().hex}"))
            step("лише X-User-Id", 401, call("GET", "/v1/me", {"X-User-Id": owner}))

            created = call(
                "POST", "/v1/enrollments", auth(owner) | {"Idempotency-Key": str(uuid.uuid4())}, {"class_id": class_id}
            )
            created.raise_for_status()
            enrollment = created.json()["id"]
            item, missing = f"/v1/enrollments/{enrollment}", f"/v1/enrollments/{uuid.uuid4()}"
            close = f"/v1/classes/{class_id}/close"
            match = {"If-Match": '"1"'}

            def snapshot():
                return (
                    data.db.execute("SELECT * FROM enrollment WHERE id = %s", (enrollment,)).fetchone(),
                    data.db.execute("SELECT * FROM gym_class WHERE id = %s", (class_id,)).fetchone(),
                )

            anonymous, other, mine, staff = {}, auth(stranger), auth(owner), auth(trainer)
            cases = [
                ("анонім", "прочитати запис", "GET", item, anonymous, None, 401),
                ("інший відвідувач", "прочитати чужий запис", "GET", item, other, None, 404),
                ("інший відвідувач", "прочитати вигаданий id", "GET", missing, other, None, 404),
                ("інший відвідувач", "змінити чужу нотатку", "PATCH", item, other | match, {"note": "x"}, 404),
                ("інший відвідувач", "скасувати чужий запис", "POST", f"{item}/cancel", other, None, 404),
                ("інший відвідувач", "прийняти чужу пропозицію", "POST", f"{item}/accept", other | match, None, 404),
                ("тренер", "прочитати запис відвідувача", "GET", item, staff, None, 404),
                ("власник", "прочитати свій запис", "GET", item, mine, None, 200),
                ("власник", "змінити стан через PATCH", "PATCH", item, mine | match, {"status": "cancelled"}, 422),
                ("власник", "змінити власника через PATCH", "PATCH", item, mine | match, {"note": "x", "user_id": stranger}, 422),
                ("власник", "змінити версію через PATCH", "PATCH", item, mine | match, {"note": "x", "version": 99}, 422),
                ("анонім", "скасувати тренування", "POST", close, anonymous, None, 401),
                ("власник", "скасувати тренування", "POST", close, mine, None, 403),
                ("інший відвідувач", "скасувати тренування", "POST", close, other, None, 403),
                ("тренер", "скасувати своє тренування", "POST", close, staff, None, 200),
            ]
            matrix = []
            for who, what, method, path, headers, body, expected in cases:
                before = snapshot()
                response = call(method, path, headers, body)
                matrix.append(
                    {
                        "caller": who,
                        "request": what,
                        "expected": expected,
                        "status": response.status_code,
                        "type": slug(response),
                        "database_changed": snapshot() != before,
                    }
                )

            write_csv(out / "session.csv", life)
            write_csv(out / "matrix.csv", matrix)
            refused = [row for row in matrix if row["status"] >= 400]
            summary = {
                "environment": env,
                "session_steps": len(life),
                "requests": len(matrix),
                "refused": len(refused),
                "refused_that_changed_the_database": sum(row["database_changed"] for row in refused),
                "passed": all(row["status"] == row["expected"] for row in life + matrix)
                and not any(row["database_changed"] for row in refused),
            }
            write_json(out / "summary.json", summary)
            for row in life:
                print(f"{row['status']}  {row['step']}  {row['type']}")
            for row in matrix:
                print(f"{row['status']}  {row['caller']:17} {row['request']:30} {row['type']}  changed={row['database_changed']}")
        finally:
            data.db.execute("UPDATE gym_class SET trainer_id = 'u-trainer1' WHERE id = %s", (class_id,))


if __name__ == "__main__":
    main()
