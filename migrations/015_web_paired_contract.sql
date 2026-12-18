-- Paired enrollment (Web lab 6, step CONTRACT). migrate.sh runs the batched backfill migrations/pre/015.sh first. Applied only when no component of the previous version is running and
-- the backfill is complete. From here the previous version cannot INSERT into `enrollment` any more (it does not
-- write `seats`, and the column is NOT NULL): this is the boundary up to which the previous version can be restored.

DO $$
BEGIN
  IF EXISTS (SELECT 1 FROM enrollment WHERE seats IS NULL) THEN
    RAISE EXCEPTION 'contract refused: enrollment.seats is still NULL in some rows; run migrations/pre/015.sh first';
  END IF;
END $$;

ALTER TABLE enrollment ALTER COLUMN seats SET DEFAULT 1;
ALTER TABLE enrollment ALTER COLUMN seats SET NOT NULL;
DROP INDEX enrollment_seats_unset;
