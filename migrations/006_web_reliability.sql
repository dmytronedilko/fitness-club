-- Reliability of enrollment (Web part): idempotency keys, reserved seats of offers, an editable note.

ALTER TABLE gym_class
  -- seats held by open offers; changed in the same transaction as the enrollment rows
  ADD COLUMN offered integer NOT NULL DEFAULT 0 CHECK (offered >= 0),
  -- false only for classes made by the race experiment, which shows what happens without protection
  ADD COLUMN guarded boolean NOT NULL DEFAULT true;

UPDATE gym_class c
   SET offered = (SELECT count(*) FROM enrollment e WHERE e.class_id = c.id AND e.status = 'offered');

-- The check of 001 knew nothing about offers. It is replaced by one that counts them and that
-- only the experiment's classes are exempt from.
DO $$
DECLARE
  old_check text;
BEGIN
  SELECT conname INTO STRICT old_check
    FROM pg_constraint
   WHERE conrelid = 'gym_class'::regclass AND contype = 'c'
     AND pg_get_constraintdef(oid) LIKE '%enrolled <= capacity%';
  EXECUTE format('ALTER TABLE gym_class DROP CONSTRAINT %I', old_check);
END $$;

ALTER TABLE gym_class
  ADD CONSTRAINT gym_class_enrolled_not_negative CHECK (enrolled >= 0),
  ADD CONSTRAINT gym_class_seats_within_capacity CHECK (NOT guarded OR enrolled + offered <= capacity);

ALTER TABLE enrollment
  ADD COLUMN note text CHECK (char_length(note) <= 200);

-- The background sweep looks for offers whose time has run out.
CREATE INDEX enrollment_open_offers ON enrollment (offer_expires_at) WHERE status = 'offered';

-- One row per (user, operation, key). Written in the transaction of the domain change, so a key
-- is remembered exactly when its effect is.
CREATE TABLE idempotency_key (
  user_id     text        NOT NULL,
  operation   text        NOT NULL,
  key         text        NOT NULL CHECK (char_length(key) BETWEEN 8 AND 128),
  fingerprint text        NOT NULL,
  state       text        NOT NULL CHECK (state IN ('processing', 'completed')),
  status_code integer,
  response    jsonb,
  headers     jsonb,
  created_at  timestamptz NOT NULL DEFAULT now(),
  expires_at  timestamptz NOT NULL,
  PRIMARY KEY (user_id, operation, key),
  CONSTRAINT idempotency_completed_has_response
    CHECK (state <> 'completed' OR (status_code IS NOT NULL AND response IS NOT NULL))
);

CREATE INDEX idempotency_key_expiry ON idempotency_key (expires_at);
