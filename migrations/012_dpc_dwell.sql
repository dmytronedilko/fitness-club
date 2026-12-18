-- Dwell time of a visit (DPC lab 5, D5.2): one row per closed session of a member in a club.
-- A session opens with `in`, closes with `out` or, if no `out` comes, when the event-time timeout passes.

CREATE TABLE dwell_session (
  club_id    text        NOT NULL,
  member_id  text        NOT NULL,
  entered    timestamptz NOT NULL,
  left_at    timestamptz,
  seconds    integer CHECK (seconds >= 0),
  closed_by  text        NOT NULL CHECK (closed_by IN ('out', 'timeout')),
  batch_id   bigint      NOT NULL,
  written_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  PRIMARY KEY (club_id, member_id, entered),
  -- a session closed by the timeout has no leave time: its dwell time is unknown, not equal to the timeout
  CHECK ((closed_by = 'out') = (left_at IS NOT NULL AND seconds IS NOT NULL))
);

COMMENT ON TABLE dwell_session IS 'Closed sessions only; an open session lives in the state of the stream job';
