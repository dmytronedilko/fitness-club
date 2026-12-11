BEGIN;
CREATE TEMP TABLE lab_enrollment(id text PRIMARY KEY, member_id text NOT NULL, created_at timestamptz NOT NULL);
INSERT INTO lab_enrollment
SELECT i::text, 'member-'||(i%1500), '2026-01-01T00:00Z'::timestamptz + i*interval '1 ms'
FROM generate_series(1,100000) i;
ANALYZE lab_enrollment;
EXPLAIN (ANALYZE,BUFFERS)
SELECT id,created_at FROM lab_enrollment WHERE member_id='member-40'
ORDER BY created_at DESC,id DESC LIMIT 20;
CREATE INDEX lab_enrollment_page ON lab_enrollment (member_id,created_at DESC,id DESC);
EXPLAIN (ANALYZE,BUFFERS)
SELECT id,created_at FROM lab_enrollment WHERE member_id='member-40'
ORDER BY created_at DESC,id DESC LIMIT 20;
ROLLBACK;
