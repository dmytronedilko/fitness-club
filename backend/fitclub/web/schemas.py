"""Request and response bodies of the Web API. Ids are strings, money is integer minor units with a
currency, moments are ISO 8601 in UTC (the client shows them in the zone of the club)."""

from datetime import UTC, datetime
from typing import Annotated, Any, Literal

from pydantic import AfterValidator, BaseModel, ConfigDict, Field, SecretStr

from ..domain.enrollment import OnFull, Payment, Status

Moment = Annotated[datetime, AfterValidator(lambda value: value.astimezone(UTC))]


class Money(BaseModel):
    amount_minor: int
    currency: str


class Club(BaseModel):
    id: str
    name: str
    tz: str


class Trainer(BaseModel):
    id: str
    name: str


class GymClass(BaseModel):
    id: str
    title: str
    club: Club
    trainer: Trainer
    starts_at: Moment
    duration_min: int
    capacity: int
    enrolled: int
    free_seats: int
    waiting: int
    price: Money
    cancelled: bool


class ClassList(BaseModel):
    items: list[GymClass]


class ClassSummary(BaseModel):
    id: str
    title: str
    starts_at: Moment
    club: Club


class Enrollment(BaseModel):
    id: str
    class_id: str
    status: Status
    payment: Payment
    price: Money
    queue_position: int | None
    offer_expires_at: Moment | None
    note: str | None
    version: int
    created_at: Moment
    gym_class: ClassSummary
    # added in lab 6; a client of the previous version does not read them
    seats: int = 1
    partner_user_id: str | None = None


class EnrollmentPage(BaseModel):
    items: list[Enrollment]
    next_cursor: str | None


class EnrollmentCreate(BaseModel):
    # unknown fields, such as user_id or status, are refused with 422 instead of being ignored
    model_config = ConfigDict(extra="forbid")

    class_id: Annotated[str, Field(pattern=r"^[A-Za-z0-9_-]{1,128}$")]
    on_full: OnFull = OnFull.REJECT
    payment: Payment = Payment.MEMBERSHIP
    # lab 6: the second person of a paired training (two seats). A request without it takes one seat, as before.
    partner_user_id: Annotated[str | None, Field(pattern=r"^[A-Za-z0-9_-]{1,128}$")] = None


class EnrollmentUpdate(BaseModel):
    # owner, status and version cannot be changed here: such fields are refused with 422
    model_config = ConfigDict(extra="forbid")

    note: Annotated[str | None, Field(max_length=200, pattern=r"^[^\x00]*$")]


class Credentials(BaseModel):
    login: Annotated[str, Field(max_length=256)]
    password: Annotated[SecretStr, Field(max_length=1024)]


class SessionInfo(BaseModel):
    expires_at: Moment


class TokenInfo(BaseModel):
    access_token: str
    token_type: str
    expires_at: Moment


class Me(BaseModel):
    id: str
    name: str
    role: str


def money(amount_minor: int, currency: str) -> Money:
    return Money(amount_minor=amount_minor, currency=currency)


def club(row: dict[str, Any]) -> Club:
    return Club(id=row["club_id"], name=row["club_name"], tz=row["club_tz"])


class Operation(BaseModel):
    """A long operation that calls the external system (lab 4). `version` grows with every change of state."""

    id: str
    kind: str
    enrollment_id: str
    state: Literal["pending", "running", "succeeded", "failed"]
    version: int
    result: dict[str, Any] | None
    reason: str | None
    created_at: Moment
    updated_at: Moment


class WsTicket(BaseModel):
    """A one-time ticket for `GET /v1/ws?ticket=` and `GET /v1/sse?ticket=` (lab 5)."""

    ticket: str
    expires_at: Moment


class Notification(BaseModel):
    pos: int
    kind: str
    payload: dict[str, Any]
    created_at: Moment


class NotificationPage(BaseModel):
    """Notifications of the user with positions in (after, head], oldest first; `has_more`: read on from the last."""

    items: list[Notification]
    head: int
    has_more: bool


class NotificationHead(BaseModel):
    head: int


class Presence(BaseModel):
    user_id: str
    name: str
    connections: int
    gateways: list[str]


class PresenceList(BaseModel):
    items: list[Presence]
