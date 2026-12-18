-- Seat allocator (DPC lab 6, stage 10). The DPC part owns these tables (PLAN.md, section 1); the Web part only reads
-- the view `assignable_queue` and writes `applied_assignment`, the mark "this assignment is applied".

-- The resource keeps the generations that coordinators registered. The generation is the etcd revision at which
-- the owner key was created, so it only grows.
CREATE TABLE seat_generation (
  generation    bigint      PRIMARY KEY CHECK (generation > 0),
  owner         text        NOT NULL,
  registered_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

-- The assignment of a freed seat to the head of the queue. `release_id` is the id of the event `seat.released`.
-- There is deliberately NO unique key on release_id: what stops a second assignment is the check of the generation.
CREATE TABLE seat_assignment (
  assignment_id uuid        PRIMARY KEY,
  release_id    text        NOT NULL,
  class_id      text        NOT NULL,
  enrollment_id text        NOT NULL,
  generation    bigint      NOT NULL REFERENCES seat_generation (generation),
  owner         text        NOT NULL,
  lamport       bigint      NOT NULL,
  created_at    timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX seat_assignment_release ON seat_assignment (release_id);

-- The history of operations on the resource, accepted and rejected, in the order of commits.
CREATE TABLE seat_history (
  seq           bigserial   PRIMARY KEY,
  op            text        NOT NULL CHECK (op IN ('register', 'assign', 'skip')),
  owner         text        NOT NULL,
  generation    bigint      NOT NULL,
  accepted      boolean     NOT NULL,
  reason        text,
  release_id    text,
  class_id      text,
  enrollment_id text,
  assignment_id uuid,
  lamport       bigint      NOT NULL,
  at            timestamptz NOT NULL DEFAULT clock_timestamp()
);

-- How far the allocator has read each partition of `seat-events`; written in the transaction of the operation,
-- so a new owner continues exactly where the accepted work ended.
CREATE TABLE seat_progress (
  partition   integer PRIMARY KEY,
  next_offset bigint  NOT NULL CHECK (next_offset >= 0)
);

-- The logical clock of the resource (Lamport, D6.2): one row.
CREATE TABLE seat_clock (
  id      integer PRIMARY KEY CHECK (id = 1),
  lamport bigint  NOT NULL DEFAULT 0
);
INSERT INTO seat_clock VALUES (1, 0);

-- Web side: an assignment is applied once (key = assignment_id) with the outcome.
CREATE TABLE applied_assignment (
  assignment_id uuid        PRIMARY KEY,
  enrollment_id text        NOT NULL,
  outcome       text        NOT NULL,
  lamport       bigint,
  applied_at    timestamptz NOT NULL DEFAULT clock_timestamp()
);

-- What the allocator is allowed to read of the Web tables: the people who wait and have no live assignment.
-- An assignment is live while it is not applied yet or was applied as an offer; a skipped one frees the person.
CREATE VIEW assignable_queue AS
SELECT e.class_id, e.id AS enrollment_id, e.user_id, e.queue_pos
  FROM enrollment e
 WHERE e.status = 'waiting'
   AND NOT EXISTS (SELECT 1 FROM seat_assignment a LEFT JOIN applied_assignment p USING (assignment_id)
                    WHERE a.enrollment_id = e.id AND (p.assignment_id IS NULL OR p.outcome = 'offered'));

-- Whether the class is a test class without protection (the only place where FENCING=off has an effect).
CREATE VIEW class_guard AS SELECT id AS class_id, guarded FROM gym_class;
