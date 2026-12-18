"""Settings from environment variables (compose.yaml, .env). One image runs every process."""

import os


def _int(name: str, default: int) -> int:
    return int(os.environ.get(name, default))


def _float(name: str, default: float) -> float:
    return float(os.environ.get(name, default))


def _secret(name: str, default: str) -> str:
    """A secret from `NAME_FILE` (a Docker secret is mounted as a file, /run/secrets/...) or from `NAME`."""
    path = os.environ.get(name + "_FILE")
    if path:
        with open(path, encoding="utf-8") as handle:
            return handle.read().strip()
    return os.environ.get(name, default)


ROLE = os.environ.get("ROLE", "api")
INSTANCE = os.environ.get("INSTANCE", ROLE)
PORT = _int("PORT", 8000)

DATABASE_URL = _secret("DATABASE_URL", "postgresql://app:app@localhost:5432/app")
POOL_MIN = _int("POOL_MIN", 1)
POOL_SIZE = _int("POOL_SIZE", 10)
POOL_TIMEOUT_S = _float("POOL_TIMEOUT_S", 2.0)
STATEMENT_TIMEOUT_MS = _int("STATEMENT_TIMEOUT_MS", 2000)

KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9094")
GROUP_ID = os.environ.get("GROUP_ID", INSTANCE)
EVENTS_TOPIC = os.environ.get("EVENTS_TOPIC", "entries")

REDIS_URL = os.environ.get("REDIS_URL", "redis://localhost:6379/0")
EXTERNAL_URL = os.environ.get("EXTERNAL_URL", "http://localhost:8090")
EXTERNAL_TIMEOUT_S = _float("EXTERNAL_TIMEOUT_S", 8.0)  # how long the worker waits for the membership simulator
OPERATION_RETRY_AFTER_S = _int("OPERATION_RETRY_AFTER_S", 2)  # Retry-After of a pending operation
PUBLISH_BATCH = _int("PUBLISH_BATCH", 50)  # events the publisher takes in one transaction
PUBLISH_POLL_S = _float("PUBLISH_POLL_S", 0.2)  # sleep of the publisher when the outbox is empty
WORKER_ATTEMPTS = _int("WORKER_ATTEMPTS", 3)  # attempts of the worker for one event before quarantine (Д4.4)
WORKER_PAUSE_S = _float("WORKER_PAUSE_S", 2.0)  # pause between the attempts
# Live notifications (lab 5).
WS_TICKET_TTL_S = _int("WS_TICKET_TTL_S", 30)  # a ticket for /v1/ws or /v1/sse lives this long and works once
WS_BUFFER = _int("WS_BUFFER", 64)  # frames waiting for one slow connection; one more closes it with 1013 (Д5.6)
WS_HEARTBEAT_S = _float("WS_HEARTBEAT_S", 15.0)  # a heartbeat frame to the client; 0 turns it off (Д5.5)
WS_PING_TIMEOUT_S = _float("WS_PING_TIMEOUT_S", 10.0)  # no answer to a protocol ping this long: the peer is gone
DELIVERY = os.environ.get("DELIVERY", "fanout")  # fanout: gateways read `notifications`; routed: via the router (Д5.1)
ROUTE_LEASE_S = _float("ROUTE_LEASE_S", 6.0)  # a route "user - gateway" is valid this long after its last renewal
ROUTE_REMOVAL = os.environ.get("ROUTE_REMOVAL", "lease")  # lease | immediate: when the router stops using a route
NOTIFICATION_RETENTION_S = _int("NOTIFICATION_RETENTION_S", 7 * 86400)  # history kept for the feed (Д5.8)
FLAGS_URL = os.environ.get("FLAGS_URL", "http://localhost:8099")
FLAGS_CACHE_S = _float("FLAGS_CACHE_S", 2.0)  # a change of a flag reaches an instance within this time
FLAGS_STALE_S = _float("FLAGS_STALE_S", 60.0)  # the last known value is used this long when flagd is away
FLAGS_TIMEOUT_S = _float("FLAGS_TIMEOUT_S", 0.5)
APP_VERSION = os.environ.get("APP_VERSION", "dev")  # shown in X-App-Version: tells the canary from the main pool
SHUTDOWN_TIMEOUT_S = _float("SHUTDOWN_TIMEOUT_S", 20.0)  # started requests may take this long after SIGTERM
DRAIN_CLOSE_S = _float("DRAIN_CLOSE_S", 3.0)  # the gateway closes its connections one slice at a time over this time
OIDC_ISSUER = os.environ.get("OIDC_ISSUER", "http://localhost:8180/realms/project")
OIDC_INTERNAL_URL = os.environ.get("OIDC_INTERNAL_URL", OIDC_ISSUER)
CLIENT_ORIGIN = os.environ.get("CLIENT_ORIGIN", "http://localhost:8081")

# DPC API (role compute): Bearer token of the /v1 routes.
API_TOKEN = _secret("API_TOKEN", "dev-token")
RAY_ADDRESS = os.environ.get("RAY_ADDRESS", "ray://localhost:10001")
RUNNER_URL = os.environ.get("RUNNER_URL", "http://localhost:8000")
ETCD_URL = os.environ.get("ETCD_URL", "http://localhost:2379")

# Analytics (DPC labs 4 and 5): data sets and published reports live in the shared volume.
DATA_DIR = os.environ.get("DATA_DIR", "/data")
REPORTS_DIR = os.environ.get("REPORTS_DIR", "/data/reports")
PANEL_TABLE = os.environ.get("PANEL_TABLE", "panel_window")
PANEL_TOPIC = os.environ.get("PANEL_TOPIC", os.environ.get("EVENTS_TOPIC", "entries"))
WATERMARK_MINUTES = _float("WATERMARK_MINUTES", 5.0)
WINDOW_MINUTES = _int("WINDOW_MINUTES", 15)
LEASE_TTL_S = _int("LEASE_TTL_S", 5)
LEASE_POLL_S = _float("LEASE_POLL_S", 0.5)  # a coordinator without the role looks at the owner key this often
ROLE_KEY = os.environ.get("ROLE_KEY", "/roles/assigner")
SEAT_ALLOCATOR = os.environ.get(
    "SEAT_ALLOCATOR", "local"
)  # local: the Web part offers a seat at once; dpc: the DPC allocator

OTEL_ENABLED = os.environ.get("OTEL_ENABLED", "off") == "on"
OTEL_ENDPOINT = os.environ.get("OTEL_EXPORTER_OTLP_ENDPOINT", "http://localhost:4318")

# Web API: the budget of one request, idempotency keys, offers of freed seats.
REQUEST_BUDGET_S = _float("REQUEST_BUDGET_S", 5.0)
IDEMPOTENCY_TTL_S = _int("IDEMPOTENCY_TTL_S", 86400)
MAINTENANCE_PERIOD_S = _float("MAINTENANCE_PERIOD_S", 15.0)  # expired keys and expired offers
RATE_LIMIT_PER_MIN = _int("RATE_LIMIT_PER_MIN", 120)  # changing requests per user; 0 turns the limit off

# Web API: login and access (lab 3).
SESSION_TTL_S = _int("SESSION_TTL_S", 8 * 3600)
COOKIE_SECURE = os.environ.get("COOKIE_SECURE", "off") == "on"  # on behind TLS; the local stand is plain HTTP
JWT_SECRET = _secret("JWT_SECRET", "dev-only-jwt-secret-change-me-32b")
JWT_TTL_S = _int("JWT_TTL_S", 900)
LOGIN_MAX_FAILURES = _int("LOGIN_MAX_FAILURES", 5)  # failures per login; 0 turns the limit off
LOGIN_MAX_FAILURES_PER_IP = _int("LOGIN_MAX_FAILURES_PER_IP", 30)
LOGIN_WINDOW_S = _int("LOGIN_WINDOW_S", 300)
OIDC_CLIENT_ID = os.environ.get("OIDC_CLIENT_ID", "web-client")
OIDC_CLIENT_SECRET = os.environ.get("OIDC_CLIENT_SECRET", "web-client-secret")
OIDC_REDIRECT_URI = os.environ.get("OIDC_REDIRECT_URI", "http://localhost:8080/v1/auth/oidc/callback")

# Experiment modes.
INVARIANT_MODE = os.environ.get("INVARIANT_MODE", "protected")  # protected | conditional | unprotected
JWT_REVOCATION = os.environ.get("JWT_REVOCATION", "on") == "on"
QUEUE_CAPACITY = _int("QUEUE_CAPACITY", 50)
WORKERS = _int("WORKERS", 4)
RESOURCE_MODE = os.environ.get("RESOURCE_MODE", "locked")  # locked | unprotected
EXECUTION = os.environ.get("EXECUTION", "local")  # local | ray
WORKER_MODEL = os.environ.get("WORKER_MODEL", "threads")  # threads | async
SLOW_MIN_MS = _int("SLOW_MIN_MS", 100)  # the membership check of the C06 card
SLOW_MAX_MS = _int("SLOW_MAX_MS", 400)
RACE_WINDOW_MS = _int("RACE_WINDOW_MS", 20)  # pause between check and write, unprotected mode only
DRAIN_LINGER_S = _float("DRAIN_LINGER_S", 2.0)  # after SIGTERM keep answering 503 at least this long
IN_FLIGHT_LIMIT = _int("IN_FLIGHT_LIMIT", 8)  # EXECUTION=ray: tasks submitted to Ray and not finished
RECEIVER_DELAY_MS = _int("RECEIVER_DELAY_MS", 0)  # a slow receiver of effects (D3.4)
RAY_MODE = os.environ.get("RAY_MODE", "tasks")  # tasks | actors (D3.1)
RAY_ACTORS = _int("RAY_ACTORS", 0)  # actors of RAY_MODE=actors; 0 means IN_FLIGHT_LIMIT
RAY_MAX_RETRIES = _int("RAY_MAX_RETRIES", 3)  # retries of a task after the loss of its executor
RECEIVER_URL = os.environ.get("RECEIVER_URL", "http://localhost:8000")  # where Ray executors deliver effects
RECEIVER_TIMEOUT_S = _float("RECEIVER_TIMEOUT_S", 10.0)
FENCING = os.environ.get("FENCING", "on") == "on"

# Parallel computations of the role compute (DPC lab 2).
FORECAST_BASE = _float("FORECAST_BASE", 30.0)  # A of λ(t): visitors per hour at the opening and the closing
FORECAST_PEAK = _float("FORECAST_PEAK", 90.0)  # B of λ(t): the extra at the busiest hour
COMPUTE_START_METHOD = os.environ.get("COMPUTE_START_METHOD", "forkserver")  # forkserver | spawn | fork
COMPUTE_MAX_JOBS = _int("COMPUTE_MAX_JOBS", 2)  # computations at the same time; more get 429
COMPUTE_MAX_N = _int("COMPUTE_MAX_N", 400_000_000)
COMPUTE_RAY_TIMEOUT_S = _float("COMPUTE_RAY_TIMEOUT_S", 300.0)  # how long to wait for the parts in Ray (D3.2)
COMPUTE_JOB_HISTORY = _int("COMPUTE_JOB_HISTORY", 200)  # finished computations kept for GET /v1/compute/{id}

PROBLEM_BASE = os.environ.get("PROBLEM_BASE", "https://fitclub.example/problems/")

FAULTS = os.environ.get("FAULTS", "off") == "on"
FAULT_DIR = os.environ.get("FAULT_DIR", "/faults")
