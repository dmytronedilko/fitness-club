ALTER TABLE enrollment ADD COLUMN seats integer NOT NULL DEFAULT 1;
ALTER TABLE enrollment ADD COLUMN partner_id text REFERENCES members;
ALTER TABLE enrollment ADD CONSTRAINT pair_capacity CHECK(
  (seats=1 AND partner_id IS NULL)
  OR (seats=2 AND partner_id IS NOT NULL AND partner_id<>member_id)
);
