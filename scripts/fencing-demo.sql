-- Disposable temporary tables model two writers targeting the same single seat.
BEGIN;
CREATE TEMP TABLE fencing_model(generation bigint NOT NULL);
CREATE TEMP TABLE seats_model(member_id text PRIMARY KEY, generation bigint NOT NULL);
INSERT INTO fencing_model VALUES (2);

INSERT INTO seats_model
SELECT 'first', 2 FROM fencing_model WHERE generation=2;
INSERT INTO seats_model
SELECT 'second', 1 FROM fencing_model WHERE generation=1;

DO $$
BEGIN
  IF (SELECT count(*) FROM seats_model) <> 1 THEN
    RAISE EXCEPTION 'fencing should reject the stale writer';
  END IF;
END
$$;
SELECT 'with_fence' AS scenario,count(*) FROM seats_model;

INSERT INTO seats_model VALUES ('second',1);

DO $$
BEGIN
  IF (SELECT count(*) FROM seats_model) <> 2 THEN
    RAISE EXCEPTION 'expected duplicate assignment when fence is disabled';
  END IF;
END
$$;
SELECT 'without_fence' AS scenario,count(*) FROM seats_model;
ROLLBACK;
