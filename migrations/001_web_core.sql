-- Web-owned reference data and class credits: clubs, users, the schedule, `membership`.
-- Money is bigint kopecks, moments are timestamptz, calendar dates are date in the club's time zone.

CREATE TABLE club (
  id   text PRIMARY KEY,
  name text NOT NULL,
  tz   text NOT NULL
);

CREATE TABLE app_user (
  id            text PRIMARY KEY,
  login         text NOT NULL UNIQUE,
  name          text NOT NULL,
  password_hash text NOT NULL,
  role          text NOT NULL CHECK (role IN ('user', 'staff'))
);

CREATE TABLE gym_class (
  id            text        PRIMARY KEY,
  club_id       text        NOT NULL REFERENCES club (id),
  trainer_id    text        NOT NULL REFERENCES app_user (id),
  title         text        NOT NULL,
  starts_at     timestamptz NOT NULL,
  duration_min  integer     NOT NULL CHECK (duration_min > 0),
  capacity      integer     NOT NULL CHECK (capacity > 0),
  enrolled      integer     NOT NULL DEFAULT 0 CHECK (enrolled >= 0 AND enrolled <= capacity),
  cancelled     boolean     NOT NULL DEFAULT false,
  price_kopecks bigint      NOT NULL CHECK (price_kopecks >= 0)
);

-- ADR 0001: class_credits is changed only by the Web part.
CREATE TABLE membership (
  member_id     text    PRIMARY KEY REFERENCES app_user (id),
  class_credits integer NOT NULL CHECK (class_credits >= 0),
  valid_until   date    NOT NULL
);

COMMENT ON COLUMN membership.class_credits IS 'Group class credits; written only by the Web part (ADR 0001)';
COMMENT ON COLUMN membership.valid_until IS 'Last valid day, inclusive, in the time zone of the club';
