-- Web lab 4: long operations, the transactional outbox, the log of processed messages, notifications, quarantine.
-- Written only by the Web part (api, publisher, worker).

-- An operation that calls the external system of memberships. `version` grows with every change of state.
CREATE TABLE operations (
  id            text        PRIMARY KEY,
  user_id       text        NOT NULL REFERENCES app_user (id),
  kind          text        NOT NULL CHECK (kind IN ('visit-charge')),
  enrollment_id text        NOT NULL REFERENCES enrollment (id),
  state         text        NOT NULL DEFAULT 'pending' CHECK (state IN ('pending', 'running', 'succeeded', 'failed')),
  version       integer     NOT NULL DEFAULT 1 CHECK (version > 0),
  result        jsonb,
  reason        text,
  created_at    timestamptz NOT NULL DEFAULT now(),
  updated_at    timestamptz NOT NULL DEFAULT now(),
  CONSTRAINT operations_failed_has_reason CHECK (state <> 'failed' OR reason IS NOT NULL)
);

-- A class is charged for one enrollment once: a new attempt is possible only after a failed one.
CREATE UNIQUE INDEX operations_one_charge ON operations (enrollment_id) WHERE kind = 'visit-charge' AND state <> 'failed';
CREATE INDEX operations_of_user ON operations (user_id, created_at DESC);

-- Transactional outbox: a row is written in the transaction that changes the domain state. The publisher
-- sends the rows to the broker and marks them. `id` is the id of the event (it stays the same when the row
-- is published again or the event is replayed from quarantine, so several rows may share it).
CREATE TABLE outbox (
  seq            bigserial   PRIMARY KEY,
  id             uuid        NOT NULL,
  topic          text        NOT NULL,
  message_key    text        NOT NULL,
  type           text        NOT NULL,
  entity_id      text        NOT NULL,
  entity_version integer     NOT NULL,
  envelope       jsonb       NOT NULL,
  created_at     timestamptz NOT NULL DEFAULT now(),
  published_at   timestamptz,
  attempts       integer     NOT NULL DEFAULT 0
);
CREATE INDEX outbox_unpublished ON outbox (seq) WHERE published_at IS NULL;
CREATE INDEX outbox_of_event ON outbox (id);

-- "Handler, event" pairs that have taken effect: written in the same transaction as the effect.
CREATE TABLE processed_messages (
  handler      text        NOT NULL,
  event_id     uuid        NOT NULL,
  processed_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (handler, event_id)
);

-- Notifications to users; the feed and the delivery to browsers belong to lab 5. `id` is the order of the feed.
CREATE TABLE notifications (
  id              bigserial   PRIMARY KEY,
  user_id         text        NOT NULL REFERENCES app_user (id) ON DELETE CASCADE,
  kind            text        NOT NULL,
  payload         jsonb       NOT NULL,
  source_event_id uuid        NOT NULL,
  created_at      timestamptz NOT NULL DEFAULT now(),
  UNIQUE (source_event_id, kind, user_id)
);
CREATE INDEX notifications_of_user ON notifications (user_id, id);

-- Events the worker gave up on after N attempts. The event keeps its id; `replayed_at` is set when it was sent again.
CREATE TABLE quarantine (
  event_id       uuid        PRIMARY KEY,
  topic          text        NOT NULL,
  envelope       jsonb       NOT NULL,
  reason         text        NOT NULL,
  attempts       integer     NOT NULL,
  quarantined_at timestamptz NOT NULL DEFAULT now(),
  replayed_at    timestamptz
);
