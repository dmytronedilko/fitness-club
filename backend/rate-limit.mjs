import { db, one, Problem } from './db.mjs';

export async function consumeRequest(scope, identity, limit, seconds) {
  if (!Number.isInteger(limit) || limit < 1 || !Number.isInteger(seconds) || seconds < 1)
    throw new Error('Invalid request limit configuration');
  const result = await one(db, `WITH tick AS (
      SELECT floor(extract(epoch FROM statement_timestamp())/$3)::bigint AS window_no
    ), consumed AS (
      INSERT INTO request_limits(scope,identity,window_no,used,expires_at)
      SELECT $1,$2,window_no,1,to_timestamp((window_no+1)*$3) FROM tick
      ON CONFLICT(scope,identity,window_no) DO UPDATE
      SET used=request_limits.used+1 WHERE request_limits.used<$4
      RETURNING used
    ) SELECT EXISTS(SELECT 1 FROM consumed) AS allowed,
      greatest(1,ceil((window_no+1)*$3-extract(epoch FROM statement_timestamp())))::text AS retry_after FROM tick`,
  [scope, identity, seconds, limit]);
  if (!result.allowed) throw new Problem(429, 'Забагато спроб. Повторіть пізніше.', { 'Retry-After':result.retry_after });
}

export async function cleanRequestLimits() {
  await db.query(`DELETE FROM request_limits WHERE ctid IN
    (SELECT ctid FROM request_limits WHERE expires_at<=now() LIMIT 100)`);
}
