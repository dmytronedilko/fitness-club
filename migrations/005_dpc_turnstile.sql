-- Turnstile (DPC part): the occupancy of a club, accepted requests and the ledger of applied passes.

CREATE TABLE club_load (
  club_id  text    PRIMARY KEY REFERENCES club (id),
  capacity integer NOT NULL CHECK (capacity > 0),
  inside   integer NOT NULL DEFAULT 0 CHECK (inside >= 0),
  -- false only for throw-away test clubs of the experiment without synchronisation
  guarded  boolean NOT NULL DEFAULT true,
  CONSTRAINT club_load_within_capacity CHECK (NOT guarded OR inside <= capacity)
);

COMMENT ON TABLE club_load IS 'People inside a club; written only by the DPC part';

CREATE TABLE entry_request (
  entry_id    text        PRIMARY KEY,
  member_id   text        NOT NULL,
  club_id     text        NOT NULL REFERENCES club_load (club_id),
  direction   text        NOT NULL CHECK (direction IN ('in', 'out')),
  event_time  timestamptz NOT NULL,
  state       text        NOT NULL DEFAULT 'queued'
              CHECK (state IN ('queued', 'processing', 'done', 'rejected', 'failed')),
  reason      text,
  created_at  timestamptz NOT NULL DEFAULT now(),
  finished_at timestamptz,
  CONSTRAINT entry_request_finished CHECK ((state IN ('done', 'rejected', 'failed')) = (finished_at IS NOT NULL)),
  CONSTRAINT entry_request_reason   CHECK (state NOT IN ('rejected', 'failed') OR reason IS NOT NULL)
);

CREATE INDEX entry_request_unfinished ON entry_request (state) WHERE state IN ('queued', 'processing');

-- One row per applied pass through the turnstile. The primary key is what makes the effect of an
-- entry_id unique (lab 3 relies on it).
CREATE TABLE visit_ledger (
  entry_id   text        PRIMARY KEY REFERENCES entry_request (entry_id),
  member_id  text        NOT NULL,
  club_id    text        NOT NULL REFERENCES club_load (club_id),
  direction  text        NOT NULL CHECK (direction IN ('in', 'out')),
  applied_at timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX visit_ledger_of_club ON visit_ledger (club_id);

INSERT INTO club_load (club_id, capacity) VALUES ('club-center', 80), ('club-saltivka', 50);
