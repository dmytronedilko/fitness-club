CREATE TABLE report_publication (
  name text PRIMARY KEY,
  run_id text NOT NULL REFERENCES report_runs,
  directory text NOT NULL,
  published_at timestamptz NOT NULL DEFAULT now()
);
