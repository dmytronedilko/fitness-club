"""Lab 3 on the running stand: sessions, access to objects, the staff action, cross-site requests, JWT."""

import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta

import argon2
import httpx
import pytest
from test_stack_enrollments import APP_A, APP_B, WEB, Stand, assert_problem, auth, enroll, get

pytestmark = pytest.mark.stack

PASSWORD = "stack-test-password"
# light parameters: the server verifies with the parameters stored in the hash
HASH = argon2.PasswordHasher(time_cost=1, memory_cost=8192, parallelism=1).hash(PASSWORD)


@pytest.fixture
def stand():
    s = Stand()
    yield s
    s.close()


def address() -> dict[str, str]:
    """A made-up client address, so that tests do not share the per-address counter of failed logins."""
    return {"X-Forwarded-For": f"test-{uuid.uuid4().hex}"}


def login(name: str, password: str = PASSWORD, base: str = APP_A, path: str = "login", headers=None) -> httpx.Response:
    body = {"login": name, "password": password}
    return httpx.post(f"{base}/v1/auth/{path}", json=body, headers=headers or address(), timeout=15)


def cookie_of(response: httpx.Response) -> dict[str, str]:
    return {"Cookie": f"session={response.cookies['session']}"}


def me(headers: dict[str, str], base: str = WEB) -> httpx.Response:
    return httpx.get(f"{base}/v1/me", headers=headers)


def close(user: str, class_id: str) -> httpx.Response:
    return httpx.post(f"{WEB}/v1/classes/{class_id}/close", headers=auth(user), timeout=15)


def class_of(stand: Stand, trainer: str, **kwargs) -> str:
    class_id = stand.gym_class(**kwargs)
    stand.db.execute("UPDATE gym_class SET trainer_id = %s WHERE id = %s", (trainer, class_id))
    return class_id


# --- О3.1 login, logout, lifetime


def test_a_login_made_on_one_instance_works_on_the_other(stand):
    user = stand.user(password_hash=HASH)
    response = login(user, base=APP_A)
    assert response.status_code == 200, response.text
    cookie = response.headers["set-cookie"].lower()
    assert "httponly" in cookie and "samesite=lax" in cookie
    answer = me(cookie_of(response), base=APP_B)
    assert answer.json() == {"id": user, "name": "Test", "role": "user"}


def test_logout_on_one_instance_ends_the_session_on_the_other(stand):
    session = cookie_of(login(stand.user(password_hash=HASH), base=APP_A))
    assert httpx.post(f"{APP_B}/v1/auth/logout", headers=session).status_code == 204
    assert_problem(me(session, base=APP_A), 401, "unauthenticated")
    assert_problem(httpx.post(f"{APP_A}/v1/auth/logout", headers=session), 401, "unauthenticated")


def test_an_expired_session_is_refused(stand):
    user = stand.user()
    assert me(auth(user)).status_code == 200
    stand.db.execute("UPDATE session SET expires_at = now() - interval '1 second' WHERE user_id = %s", (user,))
    assert_problem(me(auth(user)), 401, "unauthenticated")


def test_the_cookie_value_is_not_in_the_database(stand):
    response = login(stand.user(password_hash=HASH))
    token = response.cookies["session"]
    assert stand.db.execute("SELECT count(*) FROM session WHERE token_hash = %s", (token,)).fetchone()[0] == 0


def test_logging_in_again_replaces_the_session_the_browser_had(stand):
    user = stand.user(password_hash=HASH)
    first = cookie_of(login(user))
    second = login(user, headers=address() | first)
    assert me(cookie_of(second)).status_code == 200
    assert_problem(me(first), 401, "unauthenticated")


def test_a_wrong_password_and_an_unknown_login_get_the_same_answer(stand):
    wrong = login(stand.user(password_hash=HASH), "not-the-password")
    unknown = login(f"nobody-{uuid.uuid4().hex}")
    assert_problem(wrong, 401, "invalid-credentials")
    assert wrong.json() == unknown.json()


def test_the_demo_trainer_of_the_seed_is_staff():
    response = login("trainer1", "trainer-pass")
    assert response.status_code == 200, response.text
    session = cookie_of(response)
    assert me(session).json()["role"] == "staff"
    assert httpx.post(f"{WEB}/v1/auth/logout", headers=session).status_code == 204


def test_the_old_header_is_not_accepted(stand):
    assert_problem(me({"X-User-Id": stand.user()}), 401, "unauthenticated")


# --- О3.2 somebody else's objects


@pytest.mark.parametrize(
    ("method", "suffix", "body"),
    [("GET", "", None), ("PATCH", "", {"note": "x"}), ("POST", "/cancel", None), ("POST", "/accept", None)],
    ids=["read", "update", "cancel", "accept"],
)
def test_somebody_elses_enrollment_looks_exactly_like_a_missing_one(stand, method, suffix, body):
    created = enroll(stand.user(), stand.gym_class()).json()
    before = stand.db.execute("SELECT * FROM enrollment WHERE id = %s", (created["id"],)).fetchone()
    headers = auth(stand.user()) | {"If-Match": '"1"'}
    foreign = httpx.request(method, f"{WEB}/v1/enrollments/{created['id']}{suffix}", headers=headers, json=body)
    missing = httpx.request(method, f"{WEB}/v1/enrollments/{uuid.uuid4()}{suffix}", headers=headers, json=body)
    assert_problem(foreign, 404, "enrollment-not-found")
    without_path = lambda r: {k: v for k, v in r.json().items() if k != "instance"}  # noqa: E731
    assert without_path(foreign) == without_path(missing)
    assert stand.db.execute("SELECT * FROM enrollment WHERE id = %s", (created["id"],)).fetchone() == before


def test_the_list_has_no_rows_of_other_users(stand):
    class_id = stand.gym_class()
    mine, theirs = stand.user(), stand.user()
    my_id = enroll(mine, class_id).json()["id"]
    enroll(theirs, class_id)
    assert [item["id"] for item in get("/v1/enrollments", mine).json()["items"]] == [my_id]


def test_staff_do_not_read_enrollments_of_visitors_through_the_visitor_routes(stand):
    created = enroll(stand.user(), stand.gym_class()).json()
    staff = stand.user(credits=None, role="staff")
    assert_problem(get(f"/v1/enrollments/{created['id']}", staff), 404, "enrollment-not-found")


# --- О3.2 the staff action


def test_a_visitor_cannot_close_a_class(stand):
    class_id = stand.gym_class()
    assert_problem(close(stand.user(), class_id), 403, "staff-only")
    assert stand.db.execute("SELECT cancelled FROM gym_class WHERE id = %s", (class_id,)).fetchone() == (False,)


def test_without_a_session_closing_is_a_401(stand):
    assert_problem(httpx.post(f"{WEB}/v1/classes/{stand.gym_class()}/close"), 401, "unauthenticated")


def test_another_trainers_class_looks_like_a_missing_one(stand):
    owner, other = stand.user(credits=None, role="staff"), stand.user(credits=None, role="staff")
    class_id = class_of(stand, owner)
    try:
        assert_problem(close(other, class_id), 404, "class-not-found")
        assert_problem(close(other, "no-such-class"), 404, "class-not-found")
        assert stand.db.execute("SELECT cancelled FROM gym_class WHERE id = %s", (class_id,)).fetchone() == (False,)
    finally:
        stand.db.execute("UPDATE gym_class SET trainer_id = 'u-trainer1' WHERE id = %s", (class_id,))


def test_closing_cancels_the_class_with_everybody_in_it(stand):
    trainer = stand.user(credits=None, role="staff")
    class_id = class_of(stand, trainer, capacity=2)
    try:
        first = enroll(stand.user(), class_id).json()
        enroll(stand.user(), class_id)
        enroll(stand.user(), class_id, on_full="waitlist")
        response = close(trainer, class_id)
        assert response.status_code == 200, response.text
        assert (response.json()["cancelled"], response.json()["enrolled"], response.json()["waiting"]) == (True, 0, 0)
        rows = stand.db.execute("SELECT status, version FROM enrollment WHERE class_id = %s", (class_id,)).fetchall()
        assert [status for status, _ in rows] == ["cancelled"] * 3
        assert stand.db.execute("SELECT version FROM enrollment WHERE id = %s", (first["id"],)).fetchone() == (2,)
        again = close(trainer, class_id)
        assert again.json() == response.json()
        assert stand.db.execute("SELECT version FROM enrollment WHERE id = %s", (first["id"],)).fetchone() == (2,)
        assert_problem(enroll(stand.user(), class_id), 409, "class-cancelled")
    finally:
        stand.db.execute("UPDATE gym_class SET trainer_id = 'u-trainer1' WHERE id = %s", (class_id,))


def test_a_class_that_has_started_cannot_be_closed(stand):
    trainer = stand.user(credits=None, role="staff")
    class_id = class_of(stand, trainer, starts_in=timedelta(minutes=-5))
    try:
        assert_problem(close(trainer, class_id), 409, "class-started")
    finally:
        stand.db.execute("UPDATE gym_class SET trainer_id = 'u-trainer1' WHERE id = %s", (class_id,))


def test_closing_and_enrolling_at_the_same_time_leave_nobody_enrolled(stand):
    trainer = stand.user(credits=None, role="staff")
    class_id = class_of(stand, trainer, capacity=40)
    users = [stand.user() for _ in range(30)]
    try:
        with ThreadPoolExecutor(max_workers=16) as pool:
            enrolling = [pool.submit(enroll, user, class_id) for user in users[:15]]
            closing = pool.submit(close, trainer, class_id)
            enrolling += [pool.submit(enroll, user, class_id) for user in users[15:]]
            codes = {future.result().status_code for future in enrolling}
            assert closing.result().status_code == 200
        assert codes <= {201, 409}
        active = "SELECT count(*) FROM enrollment WHERE class_id = %s AND status <> 'cancelled'"
        assert stand.db.execute(active, (class_id,)).fetchone() == (0,)
        assert stand.state(class_id)[0] == 0
    finally:
        stand.db.execute("UPDATE gym_class SET trainer_id = 'u-trainer1' WHERE id = %s", (class_id,))


def test_the_role_is_read_on_every_request(stand):
    staff = stand.user(credits=None, role="staff")
    class_id = class_of(stand, staff)
    stand.db.execute("UPDATE app_user SET role = 'user' WHERE id = %s", (staff,))
    try:
        assert_problem(close(staff, class_id), 403, "staff-only")
    finally:
        stand.db.execute("UPDATE gym_class SET trainer_id = 'u-trainer1' WHERE id = %s", (class_id,))


# --- О3.3 requests of other sites, with a valid cookie


@pytest.mark.parametrize(
    "extra",
    [
        {"Origin": "http://localhost:8082", "Sec-Fetch-Site": "same-site"},
        {"Origin": "http://127.0.0.1:8082", "Sec-Fetch-Site": "cross-site"},
        {"Origin": "http://evil.example"},
        {"Origin": "null"},
        {"Sec-Fetch-Site": "cross-site"},
        {"Sec-Fetch-Site": "same-site"},
    ],
)
def test_a_foreign_request_with_a_valid_cookie_changes_nothing(stand, extra):
    user, class_id = stand.user(), stand.gym_class()
    headers = auth(user) | extra | {"Idempotency-Key": str(uuid.uuid4())}
    response = httpx.post(f"{WEB}/v1/enrollments", json={"class_id": class_id}, headers=headers)
    assert_problem(response, 403, "cross-origin-request")
    assert stand.state(class_id) == (0, 0)
    keys = stand.db.execute("SELECT count(*) FROM idempotency_key WHERE user_id = %s", (user,)).fetchone()
    assert keys == (0,)


def test_the_same_request_from_our_client_goes_through(stand):
    user, class_id = stand.user(), stand.gym_class()
    headers = auth(user) | {"Origin": "http://localhost:8081", "Sec-Fetch-Site": "same-site"}
    headers |= {"Idempotency-Key": str(uuid.uuid4())}
    response = httpx.post(f"{WEB}/v1/enrollments", json={"class_id": class_id}, headers=headers)
    assert response.status_code == 201, response.text
    assert response.headers["access-control-allow-origin"] == "http://localhost:8081"
    assert response.headers["access-control-allow-credentials"] == "true"


# --- Д3.1 JWT


def bearer(response: httpx.Response) -> dict[str, str]:
    assert response.status_code == 200, response.text
    return {"Authorization": f"Bearer {response.json()['access_token']}"}


def test_a_token_issued_by_one_instance_works_on_the_other(stand):
    user = stand.user(password_hash=HASH)
    assert me(bearer(login(user, path="token", base=APP_A)), base=APP_B).json()["id"] == user


def test_a_revoked_token_is_refused_by_both_instances(stand):
    user = stand.user(password_hash=HASH)
    token, another = bearer(login(user, path="token")), bearer(login(user, path="token"))
    assert httpx.post(f"{APP_A}/v1/auth/logout", headers=token).status_code == 204
    for base in (APP_A, APP_B):
        assert_problem(me(token, base=base), 401, "unauthenticated")
    assert me(another).status_code == 200  # revocation is per token


def test_a_bad_token_does_not_fall_back_to_a_valid_cookie(stand):
    assert_problem(me(auth(stand.user()) | {"Authorization": "Bearer garbage"}), 401, "unauthenticated")


# --- Д3.3 failed attempts


def test_after_five_failures_the_login_is_locked_on_both_instances(stand):
    user = stand.user(password_hash=HASH)
    for n in range(5):
        assert_problem(login(user, "wrong", base=(APP_A, APP_B)[n % 2]), 401, "invalid-credentials")
    for base in (APP_A, APP_B):
        refused = login(user, "wrong", base=base)
        assert_problem(refused, 429, "too-many-login-attempts")
        assert 1 <= int(refused.headers["retry-after"]) <= 300
    # the right password does not help, and neither does the other way of logging in
    assert_problem(login(user), 429, "too-many-login-attempts")
    assert_problem(login(user, path="token"), 429, "too-many-login-attempts")
    assert login(stand.user(password_hash=HASH)).status_code == 200  # other logins are not affected


def test_a_successful_login_resets_the_counter_of_the_login(stand):
    user = stand.user(password_hash=HASH)
    for _ in range(4):
        assert_problem(login(user, "wrong"), 401, "invalid-credentials")
    assert login(user).status_code == 200
    for _ in range(5):
        assert_problem(login(user, "wrong"), 401, "invalid-credentials")


def test_parallel_guesses_cannot_pass_the_limit_together(stand):
    user = stand.user(password_hash=HASH)
    with ThreadPoolExecutor(max_workers=30) as pool:
        codes = list(pool.map(lambda n: login(user, "wrong", base=(APP_A, APP_B)[n % 2]).status_code, range(30)))
    assert sorted(codes) == [401] * 5 + [429] * 25
