import { traces } from './events.mjs';
import { verifySession } from './jwt.mjs';
import pg from 'pg';
import { createHash, randomUUID } from 'node:crypto';
import { unlinkSync, writeSync } from 'node:fs';
import { setTimeout as delay } from 'node:timers/promises';

export const env = process.env;
export { delay, randomUUID };
export const db = new pg.Pool({
  connectionString: env.DATABASE_URL,
  max: Number(env.DB_POOL ?? 8),
  connectionTimeoutMillis: 1500,
  statement_timeout: 8000,
  idle_in_transaction_session_timeout: 15000,
});
db.on('error', error => console.error('database.idle', error.code));

export const rows = async (client, sql, params = []) => (await client.query(sql, params)).rows;
export const one = async (client, sql, params = []) => (await rows(client, sql, params))[0];
export async function transaction(work) {
  const client = await db.connect();
  try {
    await client.query('BEGIN');
    const result = await work(client);
    await client.query('COMMIT');
    return result;
  } catch (error) {
    await client.query('ROLLBACK').catch(() => {});
    throw error;
  } finally {
    client.release();
  }
}
export class Problem extends Error {
  constructor(status, detail, headers = {}) {
    super(detail);
    this.statusCode = status;
    this.headers = headers;
  }
}
export function requireValue(test, status, message) {
  if (!test) throw new Problem(status, message);
}
export const digest = value => createHash('sha256').update(value).digest('hex');
export function validate(body, required, optional = []) {
  requireValue(body && typeof body === 'object' && !Array.isArray(body)
    && required.every(key => Object.hasOwn(body, key))
    && Object.keys(body).every(key => required.includes(key) || optional.includes(key)),
  422, 'Поля запиту не відповідають контракту');
}
export function identifier(value) {
  requireValue(typeof value === 'string' && /^[a-zA-Z0-9_-]{1,100}$/.test(value), 422, 'Некоректний ідентифікатор');
  return value;
}
export function bearer(request) {
  return /^Bearer ([^\s]+)$/.exec(request.headers.authorization ?? '')?.[1];
}
export async function session(request) {
  const token = bearer(request);
  requireValue(token, 401, 'Потрібен вхід');
  const jwt=token.includes('.');
  const claims=jwt&&env.SESSION_JWT_SECRET?verifySession(token,env.SESSION_JWT_SECRET):null;
  requireValue(!jwt||claims,401,'Сесію завершено');
  const user = await one(db, `SELECT s.token,m.id,m.role,m.login FROM sessions s
      JOIN members m ON m.id=s.member_id WHERE token=$1 AND expires_at>now()`, [digest(token)]);
  requireValue(user&&(!jwt||user.id===claims.sub), 401, 'Сесію завершено');
  return user;
}
export function serviceAuth(request) {
  requireValue(bearer(request) === (env.SERVICE_TOKEN || 'fitness-lab-token'), 401, 'Потрібен токен сервісу');
}
export function fault(name) {
  if (env.FAULTS !== 'on') return;
  try {
    unlinkSync('/faults/' + name);
  } catch (error) {
    if (error.code === 'ENOENT') return;
    throw error;
  }
  writeSync(2, JSON.stringify({ event: 'fault.hit', name, instance: env.INSTANCE }) + '\n');
  // Self-signals such as SIGKILL can be ignored when Node is container PID 1.
  process.exit(87);
}
export async function outbox(client, type, entity, version, data, topic = 'domain-events', id = randomUUID()) {
  const event = { id, type, entity_id: entity, version, event_time: new Date().toISOString(), data, traceparent:traces.getStore()?.traceparent };
  await client.query('INSERT INTO outbox(id,topic,entity_id,payload) VALUES ($1,$2,$3,$4)', [id, topic, entity, event]);
  return event;
}
export async function notify(client, member, type, data, id = randomUUID()) {
  // Commit positions in order for each recipient, even across different app instances.
  await client.query('SELECT id FROM members WHERE id=$1 FOR NO KEY UPDATE', [member]);
  const payload = { id, type, ...data, traceparent:traces.getStore()?.traceparent };
  const row = await one(client, `INSERT INTO notifications(member_id,event_id,payload)
    VALUES ($1,$2,$3) ON CONFLICT(event_id) DO NOTHING RETURNING position`, [member, id, payload]);
  if (row) await outbox(client, type, member, 1, { ...payload, member_id: member, position: row.position }, 'notifications', id + ':notify');
}
export async function idempotent(client, member, operation, key, data, work) {
  requireValue(typeof key === 'string' && /^[\x21-\x7e]{1,150}$/.test(key), 400, 'Потрібен коректний Idempotency-Key');
  const lock = await one(client, 'SELECT pg_try_advisory_xact_lock(hashtextextended($1,0)) AS acquired', [JSON.stringify([member,operation,key])]);
  requireValue(lock.acquired, 409, 'Запит із цим ключем ще обробляється', { 'Retry-After': '1' });
  const hash = digest(JSON.stringify(data, Object.keys(data).sort()));
  const params = [member, operation, key];
  const old = await one(client, `SELECT hash,status,response FROM idempotency
    WHERE member_id=$1 AND operation=$2 AND key=$3 AND expires_at>now()`, params);
  if (old) {
    requireValue(old.hash === hash, 422, 'Ключ уже використано з іншими параметрами');
    return old;
  }
  const { status, response } = await work();
  await client.query(`INSERT INTO idempotency(member_id,operation,key,hash,status,response)
    VALUES ($1,$2,$3,$4,$5,$6) ON CONFLICT(member_id,operation,key) DO UPDATE SET
    hash=excluded.hash,status=excluded.status,response=excluded.response,expires_at=now()+interval '24 hours'`,
  [...params, hash, status, response]);
  return { status, response, created: true };
}
