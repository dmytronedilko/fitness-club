import { createServer } from 'node:http';
import { traceContext } from './rules.mjs';
import { db, env, rows, one, delay, transaction, digest } from './db.mjs';
const started=Date.now();
const send=(res,status,value)=>res.writeHead(status,{'Content-Type':'application/json'}).end(JSON.stringify(value));
const server=createServer(async(req,res)=>{
  const trace=traceContext(req.headers.traceparent);
  if(trace)console.log(JSON.stringify({event:'external.received',trace_id:trace.traceId}));
  try {
    if(req.url==='/effects'&&req.method==='GET')return send(res,200,{items:await rows(db,'SELECT * FROM simulator_effects ORDER BY key')});
    if(req.url!=='/visits'||req.method!=='POST')return send(res,404,{detail:'Unknown endpoint'});
    const key=req.headers['idempotency-key'];
    if(typeof key!=='string'||!/^[a-f0-9-]{36}$/.test(key))return send(res,400,{detail:'Missing operation key'});
    const prior=await one(db,'SELECT result FROM simulator_effects WHERE key=$1',[key]);
    if(prior)return send(res,200,prior.result);
    let body='';
    for await(const chunk of req){body+=chunk;if(body.length>2048)return send(res,413,{detail:'Body too large'});}
    const {member_id,zone}=JSON.parse(body);
    const seed=digest((env.SIM_SEED??'fitness')+key);
    const fraction=Number.parseInt(seed.slice(0,8),16)/2**32;
    const min=Number(env.SIM_MIN_MS??1000),max=Number(env.SIM_MAX_MS??4000);
    await delay(min+Math.floor(fraction*(max-min)));
    if(Date.now()-started<Number(env.SIM_UNAVAILABLE_MS??0)||Math.random()<Number(env.SIM_503_RATE??0.02))
      return send(res,503,{detail:'Тимчасова недоступність'});
    const result=await transaction(async client=>{
      await client.query('SELECT pg_advisory_xact_lock(hashtextextended($1,5))',[key]);
      const existing=await one(client,'SELECT result FROM simulator_effects WHERE key=$1',[key]);
      if(existing)return existing.result;
      const paid=fraction>=Number(env.SIM_REJECT_RATE??0.10)
        ?await one(client,`UPDATE membership SET visits_left=visits_left-1
          WHERE member_id=$1 AND visits_left>0 AND valid_until>=(now() AT TIME ZONE $2)::date RETURNING visits_left`,[member_id,zone]):null;
      const value=paid?{outcome:'charged',visits_left:paid.visits_left}:{outcome:'declined',reason:'Абонемент вичерпано або прострочено'};
      await client.query('INSERT INTO simulator_effects VALUES($1,$2,$3)',[key,member_id,value]);
      return value;
    });
    return send(res,200,result);
  }catch(error){console.error('simulator.error',error.code??error.name);send(res,503,{detail:'Тимчасова недоступність'});}
});
server.listen(8091,'0.0.0.0');
process.on('SIGTERM',()=>server.close(()=>db.end()));
