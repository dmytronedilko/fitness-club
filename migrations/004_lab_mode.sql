CREATE TABLE demo_unlocked_load (
  club_id text PRIMARY KEY,
  capacity integer NOT NULL,
  inside integer NOT NULL DEFAULT 0
);
INSERT INTO demo_unlocked_load VALUES ('lab',1,0);
