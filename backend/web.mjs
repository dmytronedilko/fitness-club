import { consumeRequest } from './rate-limit.mjs';
import { quarantineRoutes } from './quarantine.mjs';
import { bookingIsOpen } from './rules.mjs';
import { identityRoutes, issueSession } from './identity.mjs';
import { randomBytes, scrypt, timingSafeEqual } from 'node:crypto';
import { promisify } from 'node:util';
const hashPassword = promisify(scrypt);
import { db, rows, one, transaction, digest, randomUUID, env, delay, fault,
  Problem, requireValue, validate, identifier, session, outbox, notify, idempotent } from './db.mjs';

const publicEnrollment = 'id,member_id,class_id,status,seats,partner_id,queue_pos,offer_expires_at,version,created_at';
const active = "('enrolled','waiting','offered')";
const transactionView = (value, status = 200, headers = {}) => ({ value, status, headers });

export async function lockClass(client, classId) {
  const slot = await one(client, 'SELECT * FROM gym_class WHERE id=$1 FOR UPDATE', [classId]);
  requireValue(slot, 404, 'Тренування не знайдено');
  return slot;
}
export async function remaining(client, slot) {
  const result = await one(client, `SELECT coalesce(sum(seats),0)::int AS used FROM enrollment
    WHERE class_id=$1 AND (status='enrolled' OR (status='offered' AND offer_expires_at>clock_timestamp()))`, [slot.id]);
  return slot.capacity - result.used;
}
async function expiration(client, classId) {
  return rows(client, `UPDATE enrollment SET status='expired',version=version+1
    WHERE class_id=$1 AND status='offered' AND offer_expires_at<=clock_timestamp() RETURNING id`, [classId]);
}
function editable(slot) {
  requireValue(bookingIsOpen(slot,Date.now()), 409, 'Тренування закрите для запису');
}
const enrollmentView = row => transactionView(row, 200, { ETag: '"' + row.version + '"' });
async function ownEnrollment(client, member, id) {
  const record = await one(client, `SELECT ${publicEnrollment} FROM enrollment WHERE id=$1 AND member_id=$2`, [id, member]);
  requireValue(record, 404, 'Запис не знайдено');
  return record;
}
function mutationLimit(memberId) {
  return consumeRequest('web-mutation',memberId,Number(env.MUTATION_LIMIT??120),60);
}
async function create(request) {
  const user = await session(request);
  await mutationLimit(user.id);
  const body = request.body;
  validate(body, ['class_id'], ['partner_id']);
  identifier(body.class_id);
  if (Object.hasOwn(body, 'partner_id')) identifier(body.partner_id);
  const result = await transaction(client => idempotent(client, user.id, 'enrollment.create',
    request.headers['idempotency-key'], body, async () => {
      if (body.partner_id) requireValue(env.PAIR_BOOKING === 'on' && body.partner_id !== user.id, 422, 'Парний запис недоступний або партнер збігається з власником');
      const slot = await lockClass(client, body.class_id);
      editable(slot);
      await expiration(client, slot.id);
      const people = [user.id, ...(body.partner_id ? [body.partner_id] : [])];
      requireValue((await rows(client, 'SELECT id FROM members WHERE id=ANY($1)', [people])).length === people.length, 422, 'Партнера не знайдено');
      const duplicate = await one(client, `SELECT id FROM enrollment WHERE class_id=$1 AND status IN ${active}
        AND (member_id=ANY($2) OR partner_id=ANY($2)) LIMIT 1`, [slot.id, people]);
      requireValue(!duplicate, 409, 'Учасник уже має активний запис');
      requireValue(people.length <= slot.capacity, 409, 'Тренування має недостатню місткість');
      const waiting = await one(client, "SELECT id FROM enrollment WHERE class_id=$1 AND status='waiting' LIMIT 1", [slot.id]);
      const status = !waiting && await remaining(client, slot) >= people.length ? 'enrolled' : 'waiting';
      const response = await one(client, `INSERT INTO enrollment(id,member_id,class_id,status,seats,partner_id)
        VALUES ($1,$2,$3,$4,$5,$6) RETURNING ${publicEnrollment}`, [randomUUID(),user.id,slot.id,status,people.length,body.partner_id ?? null]);
      await outbox(client,'enrollment.created', response.id,response.version,{ member_id:user.id, status });
      if (status === 'enrolled') await notify(client,user.id,'enrollment.confirmed',{ enrollment_id:response.id });
      return { status: 201, response };
    }));
  if (result.created) fault('after_commit_before_response');
  return transactionView(result.response, result.status, { Location: '/v1/enrollments/' + result.response.id, ETag: '"' + result.response.version + '"' });
}
async function change(request, action) {
  const user = await session(request);
  await mutationLimit(user.id);
  const id = request.params.id;
  const changed = await transaction(async client => {
    const original = await ownEnrollment(client,user.id,id);
    const slot = await lockClass(client, original.class_id);
    if (action === 'accept') {
      editable(slot);
      const match = request.headers['if-match'];
      requireValue(match, 428, 'Потрібен If-Match');
      const current = await ownEnrollment(client,user.id,id);
      requireValue(match === '"' + current.version + '"', 412, 'Версія запису змінилася');
      const accepted = await one(client, `UPDATE enrollment SET status='enrolled', version=version+1,
        offer_expires_at=NULL WHERE id=$1 AND member_id=$2 AND version=$3 AND status='offered'
        AND offer_expires_at>clock_timestamp() RETURNING ${publicEnrollment}`, [id,user.id,current.version]);
      requireValue(accepted, 409, 'Активної пропозиції немає');
      await notify(client,user.id,'enrollment.confirmed',{ enrollment_id:id });
      return accepted;
    }
    const updated = await one(client, `UPDATE enrollment SET status='cancelled',version=version+1,offer_expires_at=NULL
      WHERE id=$1 AND member_id=$2 AND status IN ${active} RETURNING ${publicEnrollment}`, [id,user.id]);
    return updated ?? await ownEnrollment(client,user.id,id);
  });
  return enrollmentView(changed);
}
async function listEnrollments(request) {
  const user = await session(request);
  const limit = Number(request.query.limit ?? 20);
  requireValue(Number.isInteger(limit) && limit >= 1 && limit <= 50, 400, 'limit має бути від 1 до 50');
  let cursor = [null,null];
  if (request.query.cursor !== undefined) {
    try {
      if (typeof request.query.cursor !== 'string' || !/^[A-Za-z0-9_-]+$/.test(request.query.cursor)) throw new Error();
      cursor = JSON.parse(Buffer.from(request.query.cursor,'base64url').toString());
      if (!Array.isArray(cursor) || cursor.length !== 2 || !/^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{6}Z$/.test(cursor[0])
          || !Number.isFinite(Date.parse(cursor[0])) || !/^[a-f0-9-]{36}$/.test(cursor[1])) throw new Error();
    } catch {
      throw new Problem(400,'Некоректний курсор');
    }
  }
  const results = await rows(db,`SELECT ${publicEnrollment},
    to_char(created_at AT TIME ZONE 'UTC','YYYY-MM-DD"T"HH24:MI:SS.US"Z"') AS exact_time
    FROM enrollment WHERE member_id=$1 AND ($2::timestamptz IS NULL OR (created_at,id)<($2,$3))
    ORDER BY created_at DESC,id DESC LIMIT $4`,[user.id,...cursor,limit+1]);
  const items = results.slice(0,limit);
  const last = items.at(-1);
  const next_cursor = results.length > limit ? Buffer.from(JSON.stringify([last.exact_time,last.id])).toString('base64url') : null;
  return { items: items.map(({ exact_time, ...item }) => item), next_cursor };
}
async function close(request) {
  const user = await session(request);
  await mutationLimit(user.id);
  requireValue(user.role === 'staff',403,'Потрібна роль тренера');
  return transaction(async client => {
    const slot = await lockClass(client,request.params.id);
    requireValue(slot.trainer_id === user.id,404,'Тренування не знайдено');
    if (slot.cancelled) return { id:slot.id,cancelled:true };
    await client.query('UPDATE gym_class SET cancelled=true WHERE id=$1',[slot.id]);
    const updated = await rows(client,`UPDATE enrollment SET status='cancelled',version=version+1,offer_expires_at=NULL
      WHERE class_id=$1 AND status IN ${active} RETURNING id,member_id,partner_id`,[slot.id]);
    const recipients = new Set(updated.flatMap(row=>[row.member_id,row.partner_id]).filter(Boolean));
    for (const member of [...recipients].sort()) await notify(client,member,'class.cancelled',{ class_id:slot.id });
    await outbox(client,'class.cancelled',slot.id,1,{ class_id:slot.id });
    return { id:slot.id,cancelled:true };
  });
}
async function visits(request) {
  const user = await session(request);
  await mutationLimit(user.id);
  const id = request.params.id;
  const { response } = await transaction(client => idempotent(client,user.id,'visits.create',
    request.headers['idempotency-key'],{ enrollment_id:id }, async () => {
      const enrollment = await ownEnrollment(client,user.id,id);
      await lockClass(client,enrollment.class_id);
      const existing = await one(client,'SELECT * FROM operations WHERE enrollment_id=$1',[id]);
      if (existing) return { status:202,response:existing };
      requireValue((await ownEnrollment(client,user.id,id)).status === 'enrolled',409,'Потрібен підтверджений запис');
      const job = await one(client,`INSERT INTO operations(id,member_id,enrollment_id,status)
        VALUES ($1,$2,$3,'pending') RETURNING *`,[randomUUID(),user.id,id]);
      await outbox(client,'visit.requested',job.id,1,{ member_id:user.id,enrollment_id:id });
      return { status:202,response:job };
    }));
  return transactionView(response,202,{ Location:'/v1/operations/'+response.id, 'Retry-After':'1' });
}
export async function applyAssignments() {
  const expiredClasses = await rows(db,`SELECT DISTINCT class_id FROM enrollment
    WHERE status='offered' AND offer_expires_at<=clock_timestamp() ORDER BY class_id LIMIT 30`);
  for (const { class_id } of expiredClasses) {
    await transaction(async client => {
      await lockClass(client,class_id);
      await expiration(client,class_id);
    });
  }
  const pending = await rows(db,'SELECT id,class_id FROM assignments WHERE applied_at IS NULL ORDER BY created_at LIMIT 30');
  for (const item of pending) {
    await transaction(async client => {
      const slot = await lockClass(client,item.class_id);
      const assignment = await one(client,'SELECT * FROM assignments WHERE id=$1 AND applied_at IS NULL FOR UPDATE',[item.id]);
      if (!assignment) return;
      await expiration(client,slot.id);
      const first = await one(client,`SELECT id,member_id,seats,version FROM enrollment
        WHERE class_id=$1 AND status='waiting' ORDER BY queue_pos LIMIT 1`,[slot.id]);
      if (bookingIsOpen(slot,Date.now()) && first?.id === assignment.enrollment_id
          && first.seats <= await remaining(client,slot)) {
        const offered = await one(client,`UPDATE enrollment SET status='offered',version=version+1,
          offer_expires_at=clock_timestamp()+interval '15 minutes' WHERE id=$1 RETURNING offer_expires_at,version`,[first.id]);
        const data = { enrollment_id:first.id,assignment_id:item.id,offer_expires_at:offered.offer_expires_at };
        await outbox(client,'seat.offered',first.id,offered.version,{ ...data,member_id:first.member_id });
        await notify(client,first.member_id,'seat.offered',data);
      }
      await client.query('UPDATE assignments SET applied_at=now() WHERE id=$1',[item.id]);
    });
  }
}
export const webRoutes = [
  ['GET','/v1/classes', async () => ({ items:await rows(db,`SELECT c.*,m.login AS trainer,cl.name AS club_name,cl.zone,
    c.capacity-coalesce(sum(e.seats) FILTER (WHERE e.status='enrolled' OR (e.status='offered' AND e.offer_expires_at>now())),0)::int AS available
    FROM gym_class c JOIN clubs cl ON cl.id=c.club_id JOIN members m ON m.id=c.trainer_id
    LEFT JOIN enrollment e ON e.class_id=c.id GROUP BY c.id,m.login,cl.name,cl.zone ORDER BY c.starts_at`) })],
  ...identityRoutes,
  ...quarantineRoutes,
  ['POST','/v1/auth/login', async request => {
    validate(request.body,['login','password'],['token_format']);
    const { login,password,token_format='opaque' } = request.body;
    requireValue(typeof login==='string' && login.length<=100 && typeof password==='string' && password.length<=72,422,'Некоректні дані входу');
    requireValue(['opaque','jwt'].includes(token_format),422,'Невідомий формат токена');
    const scope=digest(JSON.stringify([request.ip,login.toLowerCase()]));
    await consumeRequest('web-login',scope,Number(env.LOGIN_LIMIT??12),60);
    const record = await one(db,'SELECT id,role,login,password_hash FROM members WHERE login=$1',[login]);
    const encoded = record?.password_hash ?? '00000000000000000000000000000000:'+'0'.repeat(64);
    const [salt,hash] = encoded.split(':');
    const candidate = await hashPassword(password,salt,32);
    const matched = timingSafeEqual(candidate,Buffer.from(hash,'hex'));
    requireValue(record && matched,401,'Помилка входу');
    const { id,role } = record;
    const user = { id,role,login };
    return issueSession(user,token_format);
  }],
  ['POST','/v1/auth/logout', async request => {
    const user = await session(request);
    await transaction(async client => {
      await client.query('DELETE FROM sessions WHERE token=$1',[user.token]);
      await outbox(client,'session.revoked',user.id,1,{ session_token:user.token },'notifications');
    });
    return transactionView(undefined,204);
  }],
  ['GET','/v1/me', async request => {
    const { id,role,login } = await session(request);
    return { id,role,login };
  }],
  ['POST','/v1/enrollments',create],
  ['GET','/v1/enrollments',listEnrollments],
  ['GET','/v1/enrollments/:id',async request => enrollmentView(await ownEnrollment(db,(await session(request)).id,request.params.id))],
  ['POST','/v1/enrollments/:id/accept',request=>change(request,'accept')],
  ['PATCH','/v1/enrollments/:id/accept',request=>change(request,'accept')],
  ['POST','/v1/enrollments/:id/cancel',request=>change(request,'cancel')],
  ['POST','/v1/classes/:id/close',close],
  ['POST','/v1/enrollments/:id/visits',visits],
  ['GET','/v1/operations/:id',async request => {
    const job = await one(db,'SELECT * FROM operations WHERE id=$1 AND member_id=$2',[request.params.id,(await session(request)).id]);
    requireValue(job,404,'Операцію не знайдено');
    return transactionView(job,200,['pending','running'].includes(job.status)?{'Retry-After':'1'}:{});
  }],
  ['POST','/v1/ws-tickets',async request=>{
    const user = await session(request);
    const ticket = randomBytes(24).toString('base64url');
    await db.query("INSERT INTO ws_tickets VALUES ($1,$2,now()+interval '30 seconds')",[digest(ticket),user.token]);
    return transactionView({ ticket,expires_in:30 },201);
  }],
  ['GET','/v1/me/notifications/head', async request=>{
    const row = await one(db,"SELECT coalesce(max(position),0)::text AS head FROM notifications WHERE member_id=$1",[(await session(request)).id]);
    return row;
  }],
  ['GET','/v1/me/notifications',async request=>{
    const after = String(request.query.after ?? '0');
    const through = String(request.query.through ?? '9223372036854775807');
    requireValue([after,through].every(value=>/^\d{1,19}$/.test(value) && BigInt(value)<=9223372036854775807n),400,'Некоректна позиція');
    const notifications=await rows(db,`SELECT position,payload FROM notifications WHERE member_id=$1
      AND position>$2 AND position<=$3 ORDER BY position LIMIT 100`,[(await session(request)).id,after,through]);
    return {items:notifications.map(({ position,payload })=>({position,...payload}))};
  }],
];
