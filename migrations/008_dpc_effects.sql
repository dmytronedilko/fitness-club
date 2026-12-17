-- DPC lab 3: the table of effects and the keys of idempotent requests. Both are written only by the DPC part.

-- One row per entry_id, the same key in every attempt of a task. The receiver claims the key first
-- (INSERT ... ON CONFLICT DO NOTHING) and fills the decision in the same transaction as the change of
-- the resource, so a second delivery of the effect finds the stored decision and changes nothing.
CREATE TABLE entry_effect (
  entry_id    text        PRIMARY KEY REFERENCES entry_request (entry_id),
  -- 'pending' exists only inside the transaction of the receiver: a committed row is always final
  decision    text        NOT NULL DEFAULT 'pending' CHECK (decision IN ('pending', 'applied', 'rejected')),
  reason      text,
  recorded_at timestamptz NOT NULL DEFAULT now(),
  CONSTRAINT entry_effect_reason CHECK ((decision = 'rejected') = (reason IS NOT NULL))
);

COMMENT ON TABLE entry_effect IS 'Decision of the receiver for an entry_id; written only by the DPC part';

-- Idempotency-Key of POST /v1/entries: the same key and body give the same answer, another body is a conflict.
CREATE TABLE entry_idempotency (
  idempotency_key text        PRIMARY KEY,
  fingerprint     text        NOT NULL,
  entry_id        text        NOT NULL,
  created_at      timestamptz NOT NULL DEFAULT now()
);
