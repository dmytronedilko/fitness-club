CREATE TABLE stream_panel_short (LIKE stream_panel INCLUDING ALL);
CREATE TABLE session_watermark (
  name text PRIMARY KEY,
  max_event_at timestamptz NOT NULL
);
CREATE TABLE session_pending (
  event_id text PRIMARY KEY,
  club_id text NOT NULL,
  member_id text NOT NULL,
  direction text NOT NULL CHECK(direction IN ('in','out')),
  event_time timestamptz NOT NULL
);
CREATE INDEX session_pending_by_time ON session_pending(event_time,event_id);
CREATE TABLE session_active (
  club_id text,
  member_id text,
  started_at timestamptz NOT NULL,
  last_at timestamptz NOT NULL,
  PRIMARY KEY(club_id,member_id)
);
CREATE TABLE stream_sessions (
  club_id text,
  member_id text,
  started_at timestamptz,
  ended_at timestamptz NOT NULL,
  reason text NOT NULL CHECK(reason IN ('out','timeout')),
  PRIMARY KEY(club_id,member_id,started_at)
);
CREATE TABLE session_committed_batches (
  batch_id bigint PRIMARY KEY
);
