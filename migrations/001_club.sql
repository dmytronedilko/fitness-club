CREATE TABLE members (
  id text PRIMARY KEY,
  login text UNIQUE NOT NULL,
  password_hash text NOT NULL,
  role text NOT NULL CHECK (role IN ('user','staff'))
);
CREATE TABLE sessions (
  token text PRIMARY KEY,
  member_id text NOT NULL REFERENCES members,
  expires_at timestamptz NOT NULL
);
CREATE TABLE clubs (
  id text PRIMARY KEY,
  zone text NOT NULL,
  name text NOT NULL
);
CREATE TABLE membership (
  member_id text PRIMARY KEY REFERENCES members,
  visits_left integer NOT NULL CHECK(visits_left>=0),
  valid_until date NOT NULL
);
CREATE TABLE gym_class (
  id text PRIMARY KEY,
  club_id text NOT NULL REFERENCES clubs,
  trainer_id text NOT NULL REFERENCES members,
  title text NOT NULL,
  starts_at timestamptz NOT NULL,
  duration_min integer NOT NULL CHECK(duration_min>0),
  capacity integer NOT NULL CHECK(capacity>0),
  price_minor integer NOT NULL CHECK(price_minor>=0),
  currency text NOT NULL CHECK(currency='UAH'),
  cancelled boolean NOT NULL DEFAULT false
);
CREATE TABLE enrollment (
  id text PRIMARY KEY,
  member_id text NOT NULL REFERENCES members,
  class_id text NOT NULL REFERENCES gym_class,
  status text NOT NULL CHECK(status IN ('enrolled','waiting','offered','expired','cancelled')),
  queue_pos bigint GENERATED ALWAYS AS IDENTITY,
  offer_expires_at timestamptz,
  version integer NOT NULL DEFAULT 1 CHECK(version>0),
  created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  CHECK (status<>'offered' OR offer_expires_at IS NOT NULL)
);
CREATE UNIQUE INDEX active_enrollment ON enrollment(class_id,member_id)
  WHERE status IN ('enrolled','waiting','offered');
CREATE INDEX enrollments_by_member ON enrollment(member_id,created_at DESC,id DESC);
CREATE INDEX class_queue ON enrollment(class_id,queue_pos) WHERE status='waiting';
CREATE INDEX offers_expiring ON enrollment(offer_expires_at,class_id) WHERE status='offered';
CREATE TABLE idempotency (
  member_id text REFERENCES members,
  operation text,
  key text,
  hash text NOT NULL,
  status integer NOT NULL,
  response jsonb NOT NULL,
  expires_at timestamptz NOT NULL DEFAULT now()+interval '24 hours',
  PRIMARY KEY(member_id,operation,key)
);
CREATE INDEX idempotency_expiry ON idempotency(expires_at);
CREATE TABLE operations (
  id text PRIMARY KEY,
  member_id text NOT NULL REFERENCES members,
  enrollment_id text NOT NULL UNIQUE REFERENCES enrollment,
  status text NOT NULL CHECK(status IN ('pending','running','succeeded','failed')),
  version integer NOT NULL DEFAULT 1 CHECK(version>0),
  result jsonb
);
CREATE TABLE outbox (
  seq bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  id text NOT NULL UNIQUE,
  topic text NOT NULL,
  entity_id text NOT NULL,
  payload jsonb NOT NULL,
  published_at timestamptz
);
CREATE INDEX outbox_pending ON outbox(seq) WHERE published_at IS NULL;
CREATE TABLE processed (
  handler text,
  event_id text,
  PRIMARY KEY(handler,event_id)
);
CREATE TABLE notifications (
  position bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  member_id text NOT NULL REFERENCES members,
  event_id text NOT NULL UNIQUE,
  payload jsonb NOT NULL
);
CREATE INDEX notifications_feed ON notifications(member_id,position);
CREATE TABLE ws_tickets (
  ticket text PRIMARY KEY,
  session_token text NOT NULL REFERENCES sessions ON DELETE CASCADE,
  expires_at timestamptz NOT NULL
);
CREATE TABLE simulator_effects (
  key text PRIMARY KEY,
  member_id text NOT NULL,
  result jsonb NOT NULL
);
CREATE TABLE club_load (
  club_id text PRIMARY KEY REFERENCES clubs,
  capacity integer NOT NULL CHECK(capacity>0),
  inside integer NOT NULL DEFAULT 0 CHECK(inside>=0 AND inside<=capacity)
);
CREATE TABLE entries (
  entry_id text PRIMARY KEY,
  idem_key text NOT NULL UNIQUE,
  member_id text NOT NULL REFERENCES members,
  club_id text NOT NULL REFERENCES club_load,
  direction text NOT NULL CHECK(direction IN ('in','out')),
  event_time timestamptz NOT NULL,
  status text NOT NULL CHECK(status IN ('queued','processing','done','rejected','failed')),
  timings jsonb NOT NULL,
  result jsonb
);
CREATE TABLE presences (
  club_id text REFERENCES clubs,
  member_id text REFERENCES members,
  entered_at timestamptz NOT NULL,
  PRIMARY KEY(club_id,member_id)
);
CREATE TABLE entry_effects (
  entry_id text PRIMARY KEY REFERENCES entries,
  result jsonb NOT NULL
);
CREATE TABLE visit_history (
  visit_id text PRIMARY KEY REFERENCES entries,
  club_id text NOT NULL REFERENCES clubs,
  member_id text NOT NULL REFERENCES members,
  start timestamptz NOT NULL,
  minutes integer NOT NULL CHECK(minutes>=0)
);
CREATE TABLE stream_input (
  event_id text PRIMARY KEY,
  club_id text NOT NULL,
  member_id text NOT NULL,
  direction text NOT NULL CHECK(direction IN ('in','out','watermark')),
  event_time timestamptz NOT NULL
);
CREATE TABLE stream_panel (
  club_id text,
  window_start timestamptz,
  window_end timestamptz NOT NULL,
  ins bigint NOT NULL,
  outs bigint NOT NULL,
  PRIMARY KEY(club_id,window_start)
);
CREATE TABLE report_runs (
  id text PRIMARY KEY,
  status text NOT NULL CHECK(status IN ('pending','running','done','failed')),
  created_at timestamptz NOT NULL DEFAULT now(),
  result jsonb,
  reference jsonb
);
CREATE TABLE coordinator_fence (
  role text PRIMARY KEY,
  generation bigint NOT NULL,
  owner text
);
INSERT INTO coordinator_fence VALUES ('seat-distributor',0,NULL);
CREATE TABLE assignments (
  id text PRIMARY KEY,
  class_id text NOT NULL REFERENCES gym_class,
  enrollment_id text NOT NULL REFERENCES enrollment,
  generation bigint NOT NULL,
  created_at timestamptz NOT NULL DEFAULT now(),
  applied_at timestamptz
);
CREATE UNIQUE INDEX one_pending_assignment ON assignments(class_id) WHERE applied_at IS NULL;
CREATE TABLE coordinator_history (
  seq bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  action text NOT NULL,
  owner text NOT NULL,
  generation bigint NOT NULL,
  current_generation bigint NOT NULL,
  accepted boolean NOT NULL,
  assigned_id text REFERENCES assignments,
  at timestamptz NOT NULL DEFAULT clock_timestamp()
);
