import { db, env, one, rows, session, transaction, delay, requireValue } from './db.mjs';
import { once } from 'node:events';

export function notificationCursor(value) {
  const str=String(value);
  requireValue(/^\d{1,19}$/.test(str)&&BigInt(str)<=9223372036854775807n,400,'Некоректна позиція');
  return str;
}

async function feed(memberId,after,through='9223372036854775807') {
  if(after!=='0'){
    const floor=await one(db,'SELECT through FROM notification_retention WHERE member_id=$1',[memberId]);
    requireValue(!floor||BigInt(after)>=BigInt(floor.through),410,'Історія за цією позицією недоступна');
  }
  return (await rows(db,`SELECT position,payload FROM notifications WHERE member_id=$1
    AND position>$2 AND position<=$3 ORDER BY position LIMIT 100`,[memberId,after,through]))
    .map(({position,payload})=>({...payload,position}));
}

async function sse(request,reply){
  const user=await session(request);
  let after=notificationCursor(request.headers['last-event-id']??request.query.after??'0');
  let items=await feed(user.id,after);
  const headers={...reply.getHeaders(),'Content-Type':'text/event-stream; charset=utf-8',
    'Cache-Control':'no-cache, no-transform','X-Accel-Buffering':'no'};
  reply.hijack();
  reply.raw.writeHead(200,headers);
  reply.raw.flushHeaders();
  try{
    for(let i=0;i<24&&!reply.raw.destroyed;i++){
      if(!await one(db,'SELECT 1 FROM sessions WHERE token=$1 AND expires_at>now()',[user.token]))break;
      for(const item of items){
        const frame='id: '+item.position+'\ndata: '+JSON.stringify(item)+'\n\n';
        if(!reply.raw.write(frame)){
          await once(reply.raw,'drain',{signal:AbortSignal.timeout(3000)});
        }
        after=item.position;
      }
      if(items.length===0)reply.raw.write(': heartbeat\n\n');
      await delay(1250);
      if(!reply.raw.destroyed)items=await feed(user.id,after);
    }
  }catch(error){
    if(error.statusCode===410&&!reply.raw.destroyed)reply.raw.write('event: reset\ndata: {}\n\n');
  }finally{reply.raw.end();}
}

export const notificationRoutes=[
  ['GET','/v1/me/presence',async request=>{
    const user=await session(request);
    return {items:await rows(db,`SELECT gateway,max(expires_at) AS expires_at FROM gateway_presence
      WHERE member_id=$1 AND expires_at>now() GROUP BY gateway ORDER BY gateway`,[user.id])};
  }],
  ['GET','/v1/me/notifications/head',async request=>{
    const user=await session(request);
    return one(db,`SELECT greatest(coalesce((SELECT max(position) FROM notifications WHERE member_id=$1),0),
      coalesce((SELECT through FROM notification_retention WHERE member_id=$1),0))::text AS head`,[user.id]);
  }],
  ['GET','/v1/me/notifications',async request=>{
    const user=await session(request);
    return {items:await feed(user.id,notificationCursor(request.query.after??'0'),
      notificationCursor(request.query.through??'9223372036854775807'))};
  }],
  ['GET','/v1/me/notifications/sse',sse],
];

export async function expireNotifications(){
  const retention=Number(env.NOTIFICATION_RETENTION_SECONDS??604800);
  const candidates=await rows(db,`SELECT DISTINCT member_id FROM notifications
    WHERE created_at<statement_timestamp()-make_interval(secs=>$1) LIMIT 20`,[retention]);
  for(const {member_id} of candidates){
    await transaction(async client=>{
      await client.query('SELECT id FROM members WHERE id=$1 FOR NO KEY UPDATE',[member_id]);
      const {position}=await one(client,`SELECT max(position) AS position FROM notifications
        WHERE member_id=$1 AND created_at<statement_timestamp()-make_interval(secs=>$2)`,[member_id,retention]);
      if(position===null)return;
      await client.query('DELETE FROM notifications WHERE member_id=$1 AND position<=$2',[member_id,position]);
      await client.query(`INSERT INTO notification_retention VALUES($1,$2) ON CONFLICT(member_id) DO UPDATE
        SET through=greatest(notification_retention.through,excluded.through)`,[member_id,position]);
    });
  }
  await db.query('DELETE FROM gateway_presence WHERE expires_at<=now()');
}
