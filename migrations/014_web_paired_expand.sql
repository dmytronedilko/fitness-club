-- Paired enrollment (Web lab 6, step EXPAND). Only adds: the previous version of the server keeps working.
--   seats            1 or 2 seats held by the enrollment; NULL means "written by a version that does not know the
--                    column" and is read as 1 until the backfill (migrations/pre/015.sh) and the CONTRACT step (015)
--   partner_user_id  the second person of a paired enrollment
-- There is deliberately no default and no NOT NULL here: a default would hide the rows the previous version writes,
-- and NOT NULL would make the previous version fail on every INSERT.

ALTER TABLE enrollment
  ADD COLUMN seats           smallint CHECK (seats IN (1, 2)),
  ADD COLUMN partner_user_id text REFERENCES app_user (id);

ALTER TABLE enrollment
  ADD CONSTRAINT enrollment_partner_needs_two_seats CHECK (partner_user_id IS NULL OR seats = 2);

-- the rows the backfill still has to visit: a small partial index, dropped by the contract step
CREATE INDEX enrollment_seats_unset ON enrollment (id) WHERE seats IS NULL;
