"""Lab 1 on the running stand: HTTP through nginx and both instances, PostgreSQL from Compose.

Every test makes its own users and classes (ids start with `t-`) and removes them afterwards,
so the demo data stays as the seed left it.
"""

import hashlib
import os
import secrets
import uuid
from datetime import UTC, date, datetime, timedelta

import httpx
import psycopg
import pytest

pytestmark = pytest.mark.stack

WEB = os.environ.get("WEB_URL", "http://localhost:8080")
APP_A = os.environ.get("APP_A_URL", "http://localhost:8001")
APP_B = os.environ.get("APP_B_URL", "http://localhost:8002")
# conftest points DATABASE_URL at nowhere for the unit tests, hence a variable of its own
DB = os.environ.get("STACK_DATABASE_URL", "postgresql://app:app@localhost:5432/app")


# user id -> token of a session made for the test, sent as the cookie of that user
SESSIONS: dict[str, str] = {}


def auth(user: str) -> dict[str, str]:
    return {"Cookie": f"session={SESSIONS[user]}"}


class Stand:
    def __init__(self) -> None:
        self.db = psycopg.connect(DB, autocommit=True)
        self.tag = f"t-{uuid.uuid4().hex[:10]}"
        self.n = 0

    def _id(self, kind: str) -> str:
        self.n += 1
        return f"{self.tag}-{kind}{self.n}"

    def user(
        self, credits: int | None = 5, valid_until: date | None = None, role: str = "user", password_hash: str = "-"
    ) -> str:
        user_id = self._id("u")
        self.db.execute("INSERT INTO app_user VALUES (%s, %s, 'Test', %s, %s)", (user_id, user_id, password_hash, role))
        token = SESSIONS[user_id] = secrets.token_urlsafe(32)
        self.db.execute(
            "INSERT INTO session (token_hash, user_id, expires_at) VALUES (%s, %s, now() + interval '1 hour')",
            (hashlib.sha256(token.encode()).hexdigest(), user_id),
        )
        if credits is not None:
            until = valid_until or date.today() + timedelta(days=365)
            self.db.execute("INSERT INTO membership VALUES (%s, %s, %s)", (user_id, credits, until))
        return user_id

    def gym_class(self, capacity: int = 5, starts_in: timedelta = timedelta(days=3), cancelled: bool = False) -> str:
        class_id = self._id("c")
        self.db.execute(
            """INSERT INTO gym_class (id, club_id, trainer_id, title, starts_at, duration_min, capacity,
                                      cancelled, price_kopecks)
               VALUES (%s, 'club-center', 'u-trainer1', 'Тестове', %s, 60, %s, %s, 25000)""",
            (class_id, datetime.now(UTC) + starts_in, capacity, cancelled),
        )
        return class_id

    def state(self, class_id: str) -> tuple[int, int]:
        """(gym_class.enrolled, number of enrollment rows) of a class, as committed in the database."""
        return self.db.execute(
            "SELECT enrolled, (SELECT count(*) FROM enrollment WHERE class_id = %(c)s) FROM gym_class WHERE id = %(c)s",
            {"c": class_id},
        ).fetchone()

    def close(self) -> None:
        like = self.tag + "-%"
        self.db.execute("DELETE FROM idempotency_key WHERE user_id LIKE %s", (like,))
        self.db.execute("DELETE FROM notifications WHERE user_id LIKE %s", (like,))
        self.db.execute("DELETE FROM operations WHERE user_id LIKE %s", (like,))
        self.db.execute(
            "DELETE FROM outbox WHERE entity_id LIKE %s OR envelope #>> '{data,user_id}' LIKE %s", (like, like)
        )
        self.db.execute("DELETE FROM enrollment WHERE user_id LIKE %s", (like,))
        self.db.execute("DELETE FROM gym_class WHERE id LIKE %s", (like,))
        self.db.execute("DELETE FROM membership WHERE member_id LIKE %s", (like,))
        self.db.execute("DELETE FROM app_user WHERE id LIKE %s", (like,))
        self.db.close()


@pytest.fixture
def stand():
    s = Stand()
    yield s
    s.close()


def enroll(user: str, class_id: str, base: str = WEB, **fields) -> httpx.Response:
    headers = {**auth(user), "Idempotency-Key": str(uuid.uuid4())}
    return httpx.post(f"{base}/v1/enrollments", json={"class_id": class_id, **fields}, headers=headers)


def get(path: str, user: str, base: str = WEB, **params) -> httpx.Response:
    return httpx.get(f"{base}{path}", params=params, headers=auth(user))


def assert_problem(response: httpx.Response, status: int, slug: str) -> None:
    assert response.status_code == status, response.text
    assert response.headers["content-type"] == "application/problem+json"
    assert response.headers["x-request-id"]
    body = response.json()
    assert body["status"] == status
    assert body["type"].endswith("/" + slug)


# --- О1.4 the main operation


def test_enrolling_answers_201_with_location_and_the_row_is_committed(stand):
    user, class_id = stand.user(), stand.gym_class()
    response = enroll(user, class_id, base=APP_A)
    assert response.status_code == 201, response.text
    body = response.json()
    assert isinstance(body["id"], str)
    assert body["status"] == "enrolled"
    assert body["class_id"] == class_id
    assert body["queue_position"] is None
    assert body["version"] == 1
    assert response.headers["location"] == f"/v1/enrollments/{body['id']}"
    assert stand.state(class_id) == (1, 1)
    # the other instance sees it immediately: the 201 was sent after the commit
    assert get(response.headers["location"], user, base=APP_B).json() == body


def test_a_missing_class_is_a_404(stand):
    assert_problem(enroll(stand.user(), "no-such-class"), 404, "class-not-found")


def test_no_seat_is_a_409_and_changes_nothing(stand):
    class_id = stand.gym_class(capacity=1)
    assert enroll(stand.user(), class_id).status_code == 201
    assert_problem(enroll(stand.user(), class_id), 409, "class-full")
    assert stand.state(class_id) == (1, 1)


def test_the_waiting_list_takes_no_seat_and_numbers_people_in_order(stand):
    class_id = stand.gym_class(capacity=1)
    assert enroll(stand.user(), class_id).json()["status"] == "enrolled"
    second = enroll(stand.user(), class_id, on_full="waitlist")
    third = enroll(stand.user(), class_id, on_full="waitlist")
    assert [r.status_code for r in (second, third)] == [201, 201]
    assert [r.json()["status"] for r in (second, third)] == ["waiting", "waiting"]
    assert [r.json()["queue_position"] for r in (second, third)] == [1, 2]
    assert stand.state(class_id) == (1, 3)


def test_a_newcomer_does_not_overtake_the_queue(stand):
    class_id = stand.gym_class(capacity=2)
    waiting = stand.user()
    stand.db.execute(
        "INSERT INTO enrollment VALUES (%s, %s, %s, 'waiting', 'membership', 0, 'UAH', 1)",
        (stand.tag + "-e1", waiting, class_id),
    )
    assert_problem(enroll(stand.user(), class_id), 409, "class-full")
    assert enroll(stand.user(), class_id, on_full="waitlist").json()["queue_position"] == 2


def test_the_same_user_cannot_take_two_places_in_one_class(stand):
    user, class_id = stand.user(), stand.gym_class()
    assert enroll(user, class_id).status_code == 201
    assert_problem(enroll(user, class_id), 409, "already-enrolled")
    assert stand.state(class_id) == (1, 1)


@pytest.mark.parametrize(
    ("class_kwargs", "slug"),
    [({"starts_in": timedelta(minutes=-1)}, "class-started"), ({"cancelled": True}, "class-cancelled")],
)
def test_a_closed_class_refuses_enrollment(stand, class_kwargs, slug):
    class_id = stand.gym_class(**class_kwargs)
    assert_problem(enroll(stand.user(), class_id), 409, slug)
    assert stand.state(class_id) == (0, 0)


@pytest.mark.parametrize(
    "user_kwargs", [{"credits": None}, {"credits": 0}, {"valid_until": date.today()}], ids=["none", "empty", "expired"]
)
def test_an_unusable_membership_is_a_409_and_a_single_visit_still_works(stand, user_kwargs):
    user, class_id = stand.user(**user_kwargs), stand.gym_class()
    assert_problem(enroll(user, class_id), 409, "membership-not-usable")
    assert stand.state(class_id) == (0, 0)
    single = enroll(user, class_id, payment="single")
    assert single.status_code == 201
    assert single.json()["price"] == {"amount_minor": 25000, "currency": "UAH"}


def test_a_failure_after_the_seat_was_taken_rolls_the_seat_back(stand):
    user, class_id = stand.user(), stand.gym_class()
    with failing_insert(stand, user, deferred=False):
        assert_problem(enroll(user, class_id), 500, "internal-error")
    assert stand.state(class_id) == (0, 0)


def test_a_failure_of_the_commit_itself_is_not_answered_with_201(stand):
    user, class_id = stand.user(), stand.gym_class()
    with failing_insert(stand, user, deferred=True):
        assert_problem(enroll(user, class_id), 500, "internal-error")
    assert stand.state(class_id) == (0, 0)


class failing_insert:
    """A trigger that rejects the enrollment of one user: at the INSERT, or (deferred) at the COMMIT."""

    def __init__(self, stand: Stand, user: str, deferred: bool) -> None:
        self.db, self.user, self.deferred = stand.db, user, deferred
        self.name = stand.tag.replace("-", "_") + "_boom"

    def __enter__(self) -> None:
        self.db.execute(
            f"""CREATE FUNCTION {self.name}() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN
                  IF NEW.user_id = '{self.user}' THEN RAISE EXCEPTION 'injected by a test'; END IF;
                  RETURN NULL;
                END $$"""
        )
        kind = "CONSTRAINT TRIGGER" if self.deferred else "TRIGGER"
        when = "DEFERRABLE INITIALLY DEFERRED" if self.deferred else ""
        self.db.execute(
            f"CREATE {kind} {self.name} AFTER INSERT ON enrollment {when} FOR EACH ROW EXECUTE FUNCTION {self.name}()"
        )

    def __exit__(self, *_) -> None:
        self.db.execute(f"DROP TRIGGER {self.name} ON enrollment")
        self.db.execute(f"DROP FUNCTION {self.name}()")


# --- О1.3 / О1.4 invalid requests


def test_broken_json_is_a_400(stand):
    response = httpx.post(
        f"{WEB}/v1/enrollments",
        content=b'{"class_id": ',
        headers={**auth(stand.user()), "Content-Type": "application/json"},
    )
    assert_problem(response, 400, "malformed-json")


@pytest.mark.parametrize(
    "body",
    [
        {},
        {"class_id": 7},
        {"class_id": ""},
        {"class_id": "a\u0000b"},
        {"class_id": "class-yoga", "payment": "cash"},
        {"class_id": "class-yoga", "on_full": "maybe"},
        {"class_id": "class-yoga", "user_id": "u-visitor2"},
        {"class_id": "class-yoga", "status": "enrolled"},
    ],
)
def test_wrong_data_is_a_422(stand, body):
    response = httpx.post(f"{WEB}/v1/enrollments", json=body, headers=auth(stand.user()))
    assert_problem(response, 422, "invalid-request")


@pytest.mark.parametrize("headers", [{}, {"X-User-Id": "u-visitor1"}, {"Cookie": "session=made-up"}])
def test_without_a_valid_session_the_answer_is_401(headers):
    assert_problem(httpx.get(f"{WEB}/v1/enrollments", headers=headers), 401, "unauthenticated")


# --- О1.2 the database refuses invalid rows by itself


@pytest.mark.parametrize(
    ("statement", "error"),
    [
        ("INSERT INTO enrollment VALUES ('{t}-x', '{u}', '{c}', 'paid', 'single', 1, 'UAH')", "CheckViolation"),
        ("INSERT INTO enrollment VALUES ('{t}-x', '{u}', '{c}', 'enrolled', 'single', -1, 'UAH')", "CheckViolation"),
        ("INSERT INTO enrollment VALUES ('{t}-x', '{u}', '{c}', 'enrolled', 'single', 1, 'USD')", "CheckViolation"),
        ("INSERT INTO enrollment VALUES ('{t}-x', '{u}', '{c}', 'waiting', 'single', 1, 'UAH')", "CheckViolation"),
        ("INSERT INTO enrollment VALUES ('{t}-x', '{u}', '{c}', 'offered', 'single', 1, 'UAH')", "CheckViolation"),
        (
            "INSERT INTO enrollment VALUES ('{t}-x', 'ghost', '{c}', 'enrolled', 'single', 1, 'UAH')",
            "ForeignKeyViolation",
        ),
        (
            "INSERT INTO enrollment VALUES ('{t}-x', '{u}', 'ghost', 'enrolled', 'single', 1, 'UAH')",
            "ForeignKeyViolation",
        ),
        ("INSERT INTO enrollment VALUES ('{t}-x', '{u}', '{c}', NULL, 'single', 1, 'UAH')", "NotNullViolation"),
        ("UPDATE gym_class SET enrolled = capacity + 1 WHERE id = '{c}'", "CheckViolation"),
        ("UPDATE membership SET class_credits = -1 WHERE member_id = '{u}'", "CheckViolation"),
    ],
)
def test_constraints(stand, statement, error):
    user, class_id = stand.user(), stand.gym_class()
    with pytest.raises(getattr(psycopg.errors, error)):
        stand.db.execute(statement.format(t=stand.tag, u=user, c=class_id))


def test_unique_active_enrollment_and_unique_queue_position(stand):
    first, second, class_id = stand.user(), stand.user(), stand.gym_class()
    insert = "INSERT INTO enrollment VALUES (%s, %s, %s, 'waiting', 'membership', 0, 'UAH', %s)"
    stand.db.execute(insert, (stand.tag + "-e1", first, class_id, 1))
    with pytest.raises(psycopg.errors.UniqueViolation, match="enrollment_one_active"):
        stand.db.execute(insert, (stand.tag + "-e2", first, class_id, 2))
    with pytest.raises(psycopg.errors.UniqueViolation, match="enrollment_queue_position"):
        stand.db.execute(insert, (stand.tag + "-e3", second, class_id, 1))


# --- О1.5 the list with a cursor


def rows_with_equal_time(stand: Stand, user: str, count: int) -> list[str]:
    moment = datetime.now(UTC) - timedelta(hours=1)
    ids = []
    for i in range(count):
        ids.append(f"{stand.tag}-e{i:02}")
        stand.db.execute(
            """INSERT INTO enrollment (id, user_id, class_id, status, payment, price_kopecks, currency, created_at)
               VALUES (%s, %s, %s, 'cancelled', 'single', 25000, 'UAH', %s)""",
            (ids[-1], user, stand.gym_class(), moment),
        )
    return ids


def test_pages_cover_every_row_once_even_when_the_time_is_the_same(stand):
    user = stand.user()
    ids = rows_with_equal_time(stand, user, 7)
    seen, cursor, bases = [], None, [APP_A, APP_B]
    for page_number in range(10):
        params = {"limit": 3} | ({"cursor": cursor} if cursor else {})
        response = get("/v1/enrollments", user, base=bases[page_number % 2], **params)
        assert response.status_code == 200
        seen += [item["id"] for item in response.json()["items"]]
        cursor = response.json()["next_cursor"]
        if cursor is None:
            break
    assert seen == sorted(ids, reverse=True)
    assert page_number == 2


def test_a_row_created_between_two_pages_does_not_shift_the_second_one(stand):
    user = stand.user()
    ids = rows_with_equal_time(stand, user, 4)
    first = get("/v1/enrollments", user, limit=2).json()
    assert enroll(user, stand.gym_class()).status_code == 201
    second = get("/v1/enrollments", user, limit=2, cursor=first["next_cursor"]).json()
    assert [i["id"] for i in first["items"] + second["items"]] == sorted(ids, reverse=True)
    assert second["next_cursor"] is None


def test_the_newest_is_first(stand):
    user = stand.user()
    older = enroll(user, stand.gym_class()).json()["id"]
    newer = enroll(user, stand.gym_class()).json()["id"]
    assert [i["id"] for i in get("/v1/enrollments", user).json()["items"]] == [newer, older]


@pytest.mark.parametrize("limit", ["0", "51", "ten"])
def test_limit_outside_1_50_is_a_422(stand, limit):
    assert_problem(get("/v1/enrollments", stand.user(), limit=limit), 422, "invalid-request")


@pytest.mark.parametrize("cursor", ["2", "garbage", "W10"])
def test_a_damaged_cursor_is_a_400(stand, cursor):
    assert_problem(get("/v1/enrollments", stand.user(), cursor=cursor), 400, "invalid-cursor")


def test_other_peoples_enrollments_are_invisible(stand):
    owner, stranger = stand.user(), stand.user()
    created = enroll(owner, stand.gym_class()).json()
    assert get("/v1/enrollments", stranger).json() == {"items": [], "next_cursor": None}
    assert_problem(get(f"/v1/enrollments/{created['id']}", stranger), 404, "enrollment-not-found")


# --- the schedule and the browser client


def test_the_schedule_shows_seats_and_the_queue(stand):
    class_id = stand.gym_class(capacity=1)
    enroll(stand.user(), class_id)
    enroll(stand.user(), class_id, on_full="waitlist")
    body = httpx.get(f"{WEB}/v1/classes/{class_id}").json()
    assert (body["capacity"], body["enrolled"], body["free_seats"], body["waiting"]) == (1, 1, 0, 1)
    assert body["club"]["tz"] == "Europe/Kyiv"
    assert body["price"] == {"amount_minor": 25000, "currency": "UAH"}
    assert body in httpx.get(f"{WEB}/v1/classes").json()["items"]


def test_an_unknown_class_page_is_a_404():
    assert_problem(httpx.get(f"{WEB}/v1/classes/no-such-class"), 404, "class-not-found")


def test_cors_allows_the_client_origin_only():
    def preflight(origin: str) -> httpx.Response:
        headers = {
            "Origin": origin,
            "Access-Control-Request-Method": "POST",
            "Access-Control-Request-Headers": "content-type,idempotency-key,if-match",
        }
        return httpx.options(f"{WEB}/v1/enrollments", headers=headers)

    allowed = preflight("http://localhost:8081")
    assert allowed.status_code == 200
    assert allowed.headers["access-control-allow-origin"] == "http://localhost:8081"
    assert allowed.headers["x-request-id"]
    assert "access-control-allow-origin" not in preflight("http://evil.example").headers
