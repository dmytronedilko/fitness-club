import { db, env, rows, one, outbox, requireValue, session, transaction, randomUUID } from './db.mjs';
import { cloudEvent } from './events.mjs';

const maximum=Number(env.EVENT_MAX_ATTEMPTS??5);

export async function failedDelivery(event, reason) {
  return transaction(async client=>{
    const {failures}=await one(client,`INSERT INTO delivery_attempts VALUES($1,1)
      ON CONFLICT(event_id) DO UPDATE SET failures=delivery_attempts.failures+1 RETURNING failures`,[event.id]);
    if (failures<maximum)return false;
    const durable=await one(client,`INSERT INTO event_quarantine(event_id,event,reason,attempts)
      VALUES($1,$2,$3,$4) ON CONFLICT DO NOTHING RETURNING event_id`,[event.id,event,reason,failures]);
    if (!durable)return true;
    if(event.type==='visit.requested') {
      await client.query(`UPDATE operations SET status='failed',version=version+1,result=$2
        WHERE id=$1 AND status IN ('pending','running')`,[event.entity_id,{reason:'Подію передано в карантин',code:'quarantine'}]);
    }
    await outbox(client,'event.quarantined',event.entity_id??event.id,1,
      {event_id:event.id, reason, attempts:failures},'domain-events.dlq');
    return true;
  });
}

export const quarantineRoutes=[
  ['GET','/v1/quarantine',async request=>{
    requireValue((await session(request)).role==='staff',403,'Доступно лише тренеру');
    return {items:await rows(db,'SELECT event_id,reason,attempts,quarantined_at FROM event_quarantine ORDER BY quarantined_at DESC LIMIT 100')};
  }],
  ['POST','/v1/quarantine/:id/replay',async request=>{
    requireValue((await session(request)).role==='staff',403,'Доступно лише тренеру');
    return transaction(async client=>{
      const stored=await one(client,'DELETE FROM event_quarantine WHERE event_id=$1 RETURNING event',[request.params.id]);
      requireValue(stored,404,'Події в карантині немає');
      requireValue(stored.event.type==='visit.requested',422,'Пошкоджена подія потребує виправлення у джерелі');
      await client.query('DELETE FROM delivery_attempts WHERE event_id=$1',[request.params.id]);
      await client.query(`UPDATE operations SET status='pending',version=version+1,result=NULL
        WHERE id=$1 AND result->>'code'='quarantine'`,[stored.event.entity_id]);
      await client.query(`INSERT INTO outbox(id,topic,entity_id,payload) VALUES ($1,'domain-events',$2,$3)`,
        [randomUUID(),stored.event.entity_id,cloudEvent(stored.event)]);
      return {status:202,value:{event_id:stored.event.id,state:'queued'}};
    });
  }],
];
