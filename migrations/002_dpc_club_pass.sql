-- DPC-owned counter of club visits, independent of membership.class_credits (ADR 0001).

CREATE TABLE club_pass (
  member_id    text    PRIMARY KEY REFERENCES app_user (id),
  entries_left integer NOT NULL CHECK (entries_left >= 0)
);

COMMENT ON COLUMN club_pass.entries_left IS 'Club visits left; written only by the DPC part (ADR 0001)';
