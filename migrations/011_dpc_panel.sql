-- Club load panel (DPC lab 5): finalized 15-minute windows written by the Spark stream job.

CREATE TABLE panel_window (
  club_id      text        NOT NULL,
  window_start timestamptz NOT NULL,
  window_end   timestamptz NOT NULL,
  in_count     integer     NOT NULL CHECK (in_count >= 0),
  out_count    integer     NOT NULL CHECK (out_count >= 0),
  -- the micro-batch that wrote the row last (bookkeeping, not a part of the result)
  batch_id     bigint      NOT NULL,
  written_at   timestamptz NOT NULL DEFAULT clock_timestamp(),
  -- the idempotency key of the sink: a replayed micro-batch overwrites the same rows, it does not add new ones
  PRIMARY KEY (club_id, window_start),
  CHECK (window_end > window_start)
);

COMMENT ON TABLE panel_window IS 'Finalized windows only: a window is written once the watermark has passed its end';

-- What the sink has seen: one row per (query, micro-batch). `attempts` > 1 means the batch was delivered again
-- after a restart; the upsert above makes the second delivery harmless.
CREATE TABLE panel_batch_log (
  query_name       text        NOT NULL,
  batch_id         bigint      NOT NULL,
  window_rows      integer     NOT NULL,
  attempts         integer     NOT NULL DEFAULT 1,
  first_written_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  last_written_at  timestamptz NOT NULL DEFAULT clock_timestamp(),
  PRIMARY KEY (query_name, batch_id)
);
