-- Enrollments and the waiting list (Web part). A row is one user's place in one class.

ALTER TABLE gym_class
  ADD COLUMN currency text NOT NULL DEFAULT 'UAH' CHECK (currency = 'UAH');

COMMENT ON COLUMN gym_class.price_kopecks IS 'Price of a single visit of the class, in kopecks of `currency`';

CREATE TABLE enrollment (
  id               text        PRIMARY KEY,
  user_id          text        NOT NULL REFERENCES app_user (id),
  class_id         text        NOT NULL REFERENCES gym_class (id),
  status           text        NOT NULL
                   CHECK (status IN ('waiting', 'offered', 'enrolled', 'expired', 'cancelled')),
  payment          text        NOT NULL CHECK (payment IN ('membership', 'single')),
  price_kopecks    bigint      NOT NULL CHECK (price_kopecks >= 0),
  currency         text        NOT NULL CHECK (currency = 'UAH'),
  queue_pos        bigint      CHECK (queue_pos > 0),
  offer_expires_at timestamptz,
  version          integer     NOT NULL DEFAULT 1 CHECK (version > 0),
  created_at       timestamptz NOT NULL DEFAULT now(),
  CONSTRAINT enrollment_waiting_has_position CHECK (status <> 'waiting' OR queue_pos IS NOT NULL),
  CONSTRAINT enrollment_offer_has_deadline   CHECK (status <> 'offered' OR offer_expires_at IS NOT NULL),
  CONSTRAINT enrollment_membership_is_free   CHECK (payment <> 'membership' OR price_kopecks = 0)
);

-- One live place per user and class. After `cancelled` or `expired` the user may enroll again.
CREATE UNIQUE INDEX enrollment_one_active ON enrollment (user_id, class_id)
  WHERE status IN ('waiting', 'offered', 'enrolled');

-- Positions in the queue of a class are never shared, so "the first in the queue" is one person.
CREATE UNIQUE INDEX enrollment_queue_position ON enrollment (class_id, queue_pos)
  WHERE queue_pos IS NOT NULL;

-- GET /v1/enrollments: own rows, newest first, keyset (created_at, id).
CREATE INDEX enrollment_of_user ON enrollment (user_id, created_at DESC, id DESC);
