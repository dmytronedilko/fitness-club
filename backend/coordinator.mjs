import { db, env, one, transaction, delay, randomUUID } from './db.mjs';
import { lockClass,remaining } from './web.mjs';
const owner=env.INSTANCE??'coordinator-a';
const endpoint=env.ETCD_URL??'http://etcd:2379';
const key=Buffer.from('/fitness/seat-distributor').toString('base64');
const value=Buffer.from(owner).toString('base64');
const ttl='5';
let stopping=false;
let logicalClock=0n;
for(const signal of ['SIGTERM','SIGINT'])process.on(signal,()=>{stopping=true;});
async function etcd(path,body,stream=false){
  const controller=new AbortController();
  const timer=setTimeout(()=>controller.abort(),1800);
  try{
    const response=await fetch(endpoint+'/v3/'+path,{method:'POST',headers:{'Content-Type':'application/json'},
      body:JSON.stringify(body),signal:controller.signal});
    if(!response.ok)throw new Error('etcd '+response.status);
    if(!stream)return await response.json();
    const reader=response.body.getReader();
    const decoder=new TextDecoder();
    let data='';
    while(true){
      const {value,done}=await reader.read();
      if(done)throw new Error('keepalive ended');
      data+=decoder.decode(value,{stream:true});
      try{return JSON.parse(data.split('\n')[0]);}catch{ /* read a complete frame */ }
    }
  }finally{
    clearTimeout(timer);
    if(stream)controller.abort();
  }
}
async function history(client,action,generation,current,accepted,id=null){
  const sent=++logicalClock;
  const {tick}=await one(client,`UPDATE coordinator_clock SET tick=greatest(tick,$1::bigint)+1
    WHERE role='seat-distributor' RETURNING tick`,[sent.toString()]);
  logicalClock=BigInt(tick)+1n;
  await client.query(`INSERT INTO coordinator_history(action,owner,generation,current_generation,accepted,
      assigned_id,caller_clock,logical_time)
    VALUES($1,$2,$3,$4,$5,$6,$7,$8)`,[action,owner,generation,current,accepted,id,sent.toString(),tick]);
  console.log(JSON.stringify({event:'coordinator.history',action,owner,generation,accepted,
    caller_clock:sent.toString(),resource_clock:tick,clock:logicalClock.toString()}));
}
async function register(generation){
  return transaction(async client=>{
    const row=await one(client,`UPDATE coordinator_fence SET generation=$1,owner=$2
      WHERE role='seat-distributor' AND generation<$1 RETURNING generation`,[generation,owner]);
    if(row)await history(client,'register',generation,row.generation,true);
    return Boolean(row);
  });
}
async function assign(generation){
  return transaction(async client=>{
    const fence=await one(client,"SELECT * FROM coordinator_fence WHERE role='seat-distributor' FOR UPDATE");
    if(fence.generation!==generation||fence.owner!==owner){
      await history(client,'stale',generation,fence.generation,false);
      return false;
    }
    const actionable=await one(client,`SELECT g.id FROM gym_class g JOIN LATERAL
      (SELECT seats,id FROM enrollment WHERE class_id=g.id AND status='waiting' ORDER BY queue_pos LIMIT 1) head ON true
      WHERE NOT g.cancelled AND g.starts_at>now()
       AND NOT EXISTS (SELECT 1 FROM assignments WHERE class_id=g.id AND applied_at IS NULL)
       AND head.seats <= g.capacity-coalesce((SELECT sum(seats) FROM enrollment WHERE class_id=g.id AND
         (status='enrolled' OR (status='offered' AND offer_expires_at>clock_timestamp()))),0)
      ORDER BY g.id LIMIT 1`);
    if(!actionable)return true;
    const slot=await lockClass(client,actionable.id);
    if(slot.cancelled||new Date(slot.starts_at)<=new Date())return true;
    const first=await one(client,"SELECT id,seats FROM enrollment WHERE class_id=$1 AND status='waiting' ORDER BY queue_pos LIMIT 1",[slot.id]);
    if(!first||first.seats>await remaining(client,slot))return true;
    const id=randomUUID();
    const row=await one(client,`INSERT INTO assignments(id,class_id,enrollment_id,generation)
      VALUES($1,$2,$3,$4) ON CONFLICT DO NOTHING RETURNING id`,[id,slot.id,first.id,generation]);
    if(row)await history(client,'assign',generation,fence.generation,true,id);
    return true;
  });
}
while(!stopping){
  let lease;
  try{
    lease=(await etcd('lease/grant',{TTL:ttl})).ID;
    const txn=await etcd('kv/txn',{compare:[{target:'VERSION',result:'EQUAL',key,version:'0'}],
      success:[{request_put:{key,value,lease}}]});
    if(txn.succeeded){
      const generation=String(txn.header.revision);
      if(await register(generation)){
        console.log(JSON.stringify({event:'leader.registered',owner,generation}));
        while(!stopping){
          const fenced=await assign(generation);
          if(!fenced)break;
          const reply=await etcd('lease/keepalive',{ID:lease},true);
          if(Number(reply.result?.TTL??0)<=0){
            const current=await one(db,"SELECT generation FROM coordinator_fence WHERE role='seat-distributor'");
            if(current.generation!==generation)await assign(generation);
            break;
          }
          await delay(700);
        }
      }
    }
  }catch(error){console.error('coordinator.retry',owner,error.code??error.message);}
  finally{if(lease)await etcd('lease/revoke',{ID:lease}).catch(()=>{});}
  if(!stopping)await delay(350);
}
await db.end();
