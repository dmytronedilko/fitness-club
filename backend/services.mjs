import { expireNotifications } from './notification-feed.mjs';
import { cloudEvent, domainEvent, traces, traceFor } from './events.mjs';
import { failedDelivery } from './quarantine.mjs';
import { cleanRequestLimits } from './rate-limit.mjs';
import { db, env, rows, one, transaction, outbox, notify, fault, delay } from './db.mjs';
import { kafka,topics } from './broker.mjs';
import { applyAssignments } from './web.mjs';
const mode=process.argv[2];
const producer=kafka.producer({allowAutoTopicCreation:false});
let stopping=false;
for(const signal of ['SIGTERM','SIGINT'])process.on(signal,()=>{stopping=true;});
async function publish(){
  await producer.connect();
  while(!stopping){
    try{
      const sent=await transaction(async client=>{
        const batch=await rows(client,`SELECT * FROM outbox WHERE published_at IS NULL
          ORDER BY seq LIMIT 20 FOR UPDATE SKIP LOCKED`);
        if(batch.length)fault('publisher_before_send');
        for(const item of batch){
          const message=item.topic==='entries'?item.payload:cloudEvent(item.payload);
          if(item.topic==='notifications'&&item.payload.data?.member_id){
            const registrations=await rows(client,`SELECT DISTINCT gateway FROM gateway_presence
              WHERE member_id=$1 AND expires_at>now() ORDER BY gateway`,[item.payload.data.member_id]);
            if(registrations.length)message.gateways=registrations.map(row=>row.gateway).join(',');
          }
          await producer.send({topic:item.topic,acks:-1,messages:[{key:item.entity_id,value:JSON.stringify(message),
            ...(message.traceparent?{headers:{traceparent:message.traceparent}}:{})}]});
          if(message.traceparent)console.log(JSON.stringify({event:'outbox.sent',event_id:message.id,traceparent:message.traceparent}));
          await client.query('UPDATE outbox SET published_at=clock_timestamp() WHERE seq=$1',[item.seq]);
        }
        return batch.length;
      });
      if(!sent)await delay(200);
    }catch(error){console.error('publisher.error',error.code??error.message);await delay(1000);}
  }
  await producer.disconnect();
}
async function handle(event){
  if (event.type!=='visit.requested') return;
  if(await one(db,"SELECT 1 FROM processed WHERE handler='visit-worker' AND event_id=$1",[event.id]))return;
  const job=await one(db,`UPDATE operations SET status='running',version=CASE WHEN status='pending' THEN version+1 ELSE version END
    WHERE id=$1 AND status IN ('pending','running') RETURNING *`,[event.entity_id]);
  if(!job)return;
  const venue=await one(db,`SELECT c.zone FROM enrollment e JOIN gym_class g ON g.id=e.class_id
    JOIN clubs c ON c.id=g.club_id WHERE e.id=$1`,[job.enrollment_id]);
  const response=await fetch(env.SIM_URL??'http://external-sim:8091/visits',{
    method:'POST',headers:{'Content-Type':'application/json','Idempotency-Key':job.id,traceparent:traces.getStore().traceparent},
    body:JSON.stringify({member_id:job.member_id,zone:venue.zone}),signal:AbortSignal.timeout(6500),
  });
  if(!response.ok)throw new Error('simulator '+response.status);
  const result=await response.json();
  fault('after_external_before_commit');
  await transaction(async client=>{
    const seen=await one(client,`INSERT INTO processed VALUES ('visit-worker',$1) ON CONFLICT DO NOTHING RETURNING event_id`,[event.id]);
    if(!seen)return;
    const charged=result.outcome==='charged';
    const updated=await one(client,`UPDATE operations SET status=$2,version=version+1,result=$3
      WHERE id=$1 RETURNING version`,[job.id,charged?'succeeded':'failed',result]);
    const type=charged?'visit.charged':'visit.declined';
    await outbox(client,type,job.id,updated.version,{member_id:job.member_id,result});
    await notify(client,job.member_id,type,{operation_id:job.id,...result},event.id);
  });
}
async function consume(){
  const consumer=kafka.consumer({groupId:'fitness-visits',sessionTimeout:30000,allowAutoTopicCreation:false});
  await consumer.connect();
  await consumer.subscribe({topic:'domain-events',fromBeginning:true});
  const finish=setInterval(()=>{ if(stopping)consumer.stop().catch(console.error); },250);
  await consumer.run({autoCommit:false,eachMessage:async({topic,partition,message,heartbeat})=>{
    let event;
    try {
      event=domainEvent(JSON.parse(message.value.toString()));
      if(typeof event?.id!=='string'||typeof event.type!=='string')throw new Error('event id or type missing');
    } catch {
      event={id:topic+':'+partition+':'+message.offset,type:'invalid'};
    }
    const trace=traceFor(event.traceparent);
    while(!stopping){
      let handled=false;
      try{
        await heartbeat();
        if(event.type==='invalid')throw new Error('Invalid event envelope');
        await traces.run(trace,()=>handle(event));
        await db.query('DELETE FROM delivery_attempts WHERE event_id=$1',[event.id]);
        handled=true;
      }catch(error){
        console.error(JSON.stringify({event:'worker.retry',event_id:event.id,trace_id:trace.traceId,error:error.code??error.message}));
        handled=await traces.run(trace,()=>failedDelivery(event,String(error.code??error.message).slice(0,300)));
        if(!handled)await delay(1000);
      }
      if(handled){
        await consumer.commitOffsets([{topic,partition,offset:(BigInt(message.offset)+1n).toString()}]);
        console.log(JSON.stringify({event:'worker.committed',event_id:event.id,trace_id:trace.traceId}));
        return;
      }
    }
  }});
  while(!stopping)await delay(250);
  clearInterval(finish);
  await consumer.disconnect();
}
async function maintain(){
  while(!stopping){
    try{
      await applyAssignments();
      await cleanRequestLimits();
      await expireNotifications();
      await db.query(`DELETE FROM idempotency WHERE ctid IN (SELECT ctid FROM idempotency WHERE expires_at<=now() LIMIT 100)`);
      await db.query(`DELETE FROM ws_tickets WHERE ctid IN (SELECT ctid FROM ws_tickets WHERE expires_at<=now() LIMIT 100)`);
      await db.query(`DELETE FROM sessions WHERE ctid IN (SELECT ctid FROM sessions WHERE expires_at<=now() LIMIT 100)`);
    }catch(error){console.error('maintenance.error',error.code??error.message);}
    await delay(500);
  }
}
if(mode==='topics'){
  const admin=kafka.admin();
  await admin.connect();
  await admin.createTopics({waitForLeaders:true,topics:topics.map(topic=>({topic,numPartitions:1,replicationFactor:1}))});
  await admin.disconnect();
}else if(mode==='publisher')await publish();
else if(mode==='worker')await consume();
else if(mode==='maintenance')await maintain();
else throw new Error('Unknown service mode');
await db.end();
