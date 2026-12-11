CREATE TABLE delivery_attempts(
  event_id text PRIMARY KEY,
  failures integer NOT NULL CHECK(failures>0)
);
CREATE TABLE event_quarantine(
  event_id text PRIMARY KEY,
  event jsonb NOT NULL,
  reason text NOT NULL,
  attempts integer NOT NULL,
  quarantined_at timestamptz NOT NULL DEFAULT now()
);
