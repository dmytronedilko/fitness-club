import assert from 'node:assert/strict';
import { randomUUID, randomBytes } from 'node:crypto';
import { execFileSync } from 'node:child_process';
import { writeFileSync } from 'node:fs';
import { createRequire } from 'node:module';
import { setTimeout as delay } from 'node:timers/promises';

const base=process.env.API_URL??'http://localhost:8080';
const token=process.env.SERVICE_TOKEN??'fitness-lab-token';
const origin=process.env.APP_ORIGIN??'http://localhost:3000';
const mode=process.argv[2]??'all';
const run=randomBytes(4).toString('hex');
const results=[];
const save=(scenario,details)=>{results.push({scenario,...details});console.log(JSON.stringify(results.at(-1)));};
const compose=(...args)=>execFileSync('docker',['compose',...args],{encoding:'utf8',stdio:['ignore','pipe','inherit']}).trim();
const sql=statement=>compose('exec','-T','postgres','psql','-U','fitness','-d','fitness','-v','ON_ERROR_STOP=1','-Atc',statement);
const uid=()=>randomUUID();
const key=()=>({'Idempotency-Key':uid()});
async function req(path,{host=base,auth,headers={},body,method=body===undefined?'GET':'POST'}={}){
  const res=await fetch(host+path,{method,headers:{...(auth?{Authorization:'Bearer '+auth}:{}),
    ...(body===undefined?{}:{'Content-Type':'application/json'}),...headers},
    body:body===undefined?undefined:JSON.stringify(body),signal:AbortSignal.timeout(125000)});
  const text=await res.text();
  let data;
  try {data=JSON.parse(text);} catch {data=text;}
  return {status:res.status,data,headers:res.headers};
}
const dpc=(path,opts={})=>req(path,{...opts,auth:token});
async function wait(work,timeout=60000){
  const end=performance.now()+timeout;
  do{
    const result=await work();
    if(result)return result;
    await delay(350);
  }while(performance.now()<end);
  throw new Error('Timeout waiting for expected state');
}
async function login(login,host){
  const response=await req('/v1/auth/login',{host,body:{login,password:'fitness-demo'}});
  assert.equal(response.status,200);
  return response.data.token;
}
function makeClass(suffix,capacity){
  const id='check-'+run+'-'+suffix;
  sql(`INSERT INTO gym_class VALUES ('${id}','lab','coach','Лабораторний сценарій',now()+interval '1 day',45,${capacity},0,'UAH',false)`);
  return id;
}
const enroll=(classId,auth,host,headers=key(),extra={})=>req('/v1/enrollments',{host,auth,headers,body:{class_id:classId,...extra}});
async function ws(auth,port){
  const require=createRequire(new URL('../backend/package.json',import.meta.url));
  const WebSocket=require('ws');
  const ticket=await req('/v1/ws-tickets',{auth,body:{}});
  assert.equal(ticket.status,201);
  const url='ws://localhost:'+port+'/v1/ws?ticket='+ticket.data.ticket;
  const connection=new WebSocket(url,{headers:{Origin:origin}});
  const messages=[];
  connection.on('message',raw=>messages.push(JSON.parse(raw.toString())));
  connection.on('error',error=>console.error('socket',error.message));
  await wait(()=>messages.find(item=>item.type==='subscribed'));
  return {connection,messages,url,WebSocket};
}
async function web(){
  const appA='http://localhost:8082',appB='http://localhost:8083';
  const authA=await login('anna',appA),authB=await login('max',appB),authC=await login('ira');
  const staff=await login('trainer');
  const id=makeClass('one',1);
  const keyed=key();
  const first=await Promise.all([enroll(id,authA,appA,keyed),enroll(id,authB,appB)]);
  assert.deepEqual(first.map(item=>item.status),[201,201]);
  assert.deepEqual(first.map(item=>item.data.status).sort(),['enrolled','waiting']);
  assert.notEqual(first[0].headers.get('X-Instance'),first[1].headers.get('X-Instance'));
  const replay=await enroll(id,authA,appB,keyed);
  assert.deepEqual(replay.data,first[0].data);
  assert.equal((await enroll('mobility',authA,appB,keyed)).status,422);
  assert.equal((await enroll(id,authA,appB,{})).status,400);
  assert.equal((await enroll(id,authA,appA,key(),{status:'enrolled'})).status,422);
  const winner=first.findIndex(item=>item.data.status==='enrolled');
  const waiting=1-winner;
  const tokens=[authA,authB];
  const ids=first.map(item=>item.data.id);
  const third=await enroll(id,authC,appB);
  assert.equal(third.data.status,'waiting');
  assert.equal((await req('/v1/enrollments/'+ids[winner],{auth:tokens[waiting]})).status,404);
  assert.equal((await req('/v1/classes/'+id+'/close',{auth:tokens[waiting],body:{}})).status,403);
  assert.equal((await req('/v1/classes',{headers:{Origin:'http://foreign.invalid'}})).status,403);
  assert.equal((await req('/v1/classes',{headers:{Origin:origin},method:'OPTIONS'})).status,204);
  const gateways=await Promise.all([ws(tokens[waiting],8085),ws(tokens[waiting],8086)]);
  try{
    const replaySocket=new gateways[0].WebSocket(gateways[0].url,{headers:{Origin:origin}});
    const reused=await new Promise(resolve=>{
      replaySocket.on('unexpected-response',(_,response)=>{response.resume();resolve(response.statusCode);});
      replaySocket.on('error',()=>{});
    });
    assert.equal(reused,401);
    const cancelled=await req('/v1/enrollments/'+ids[winner]+'/cancel',{auth:tokens[winner],body:{}});
    const again=await req('/v1/enrollments/'+ids[winner]+'/cancel',{auth:tokens[winner],body:{}});
    assert.deepEqual(cancelled.data,again.data);
    const offered=await wait(async()=>{
      const reply=await req('/v1/enrollments/'+ids[waiting],{auth:tokens[waiting]});
      return reply.data.status==='offered'&&reply;
    });
    assert.equal((await req('/v1/enrollments/'+third.data.id,{auth:authC})).data.status,'waiting');
    await Promise.all(gateways.map(gateway=>wait(()=>gateway.messages.find(item=>item.type==='seat.offered'&&item.enrollment_id===ids[waiting]))));
    const events=await req('/v1/me/notifications?after=0',{auth:tokens[waiting]});
    assert.equal(events.data.items.filter(item=>item.type==='seat.offered'&&item.enrollment_id===ids[waiting]).length,1);
    assert.equal((await req('/v1/enrollments/'+ids[waiting]+'/accept',{auth:tokens[waiting],body:{},headers:{'If-Match':'"999"'}})).status,412);
    assert.equal((await req('/v1/enrollments/'+ids[waiting]+'/accept',{auth:tokens[waiting],body:{}})).status,428);
    const accept=await req('/v1/enrollments/'+ids[waiting]+'/accept',{auth:tokens[waiting],body:{},
      headers:{'If-Match':offered.headers.get('ETag')}});
    assert.equal(accept.data.status,'enrolled');
    const visitsKey=key();
    const job=await req('/v1/enrollments/'+ids[waiting]+'/visits',{auth:tokens[waiting],body:{},headers:visitsKey});
    assert.equal(job.status,202);
    const repeated=await req('/v1/enrollments/'+ids[waiting]+'/visits',{auth:tokens[waiting],body:{},headers:visitsKey});
    assert.deepEqual(repeated.data,job.data);
    const path=job.headers.get('Location');
    assert.equal((await req(path,{auth:authC})).status,404);
    const final=await wait(async()=>{
      const response=await req(path,{auth:tokens[waiting]});
      return ['succeeded','failed'].includes(response.data.status)&&response.data;
    });
    const simulator=await req('/effects',{host:'http://localhost:8091'});
    assert.equal(simulator.data.items.filter(item=>item.key===job.data.id).length,1);
    const closed=await req('/v1/classes/'+id+'/close',{auth:staff,body:{}});
    assert.equal(closed.data.cancelled,true);
    const closeEvents=gateways.map(gateway=>new Promise(resolve=>gateway.connection.once('close',resolve)));
    assert.equal((await req('/v1/auth/logout',{auth:tokens[waiting],body:{}})).status,204);
    assert.deepEqual(await Promise.all(closeEvents),[1008,1008]);
    assert.equal((await req('/v1/me',{host:appB,auth:tokens[waiting]})).status,401);
    save('web', {instances:first.map(item=>item.headers.get('X-Instance')),transitions:['enrolled','waiting','offered','enrolled','cancelled'],
      operation:final.status,gateways:gateways.map(gateway=>gateway.messages[0].instance)});
  }finally{
    for(const gateway of gateways)gateway.connection.terminate();
  }
}
async function entries(){
  const club='check-'+run;
  sql(`INSERT INTO clubs VALUES('${club}','Europe/Kyiv','Дослід'); INSERT INTO club_load VALUES('${club}',1,0)`);
  async function submit(member,direction='in',at=new Date().toISOString()){
    const id=uid();
    const body={entry_id:id,member_id:member,club_id:club,direction,event_time:at};
    const attempt=()=>dpc('/v1/entries',{body,headers:{'Idempotency-Key':id}});
    const queued=await attempt();
    assert.equal(queued.status,202);
    const result=await wait(async()=>{
      const reply=await dpc('/v1/entries/'+id);
      return ['done','rejected','failed'].includes(reply.data.status)&&reply.data;
    });
    assert.deepEqual((await attempt()).data,queued.data);
    return result;
  }
  const joined=await Promise.all([submit('ana'),submit('max')]);
  assert.deepEqual(joined.map(result=>result.status).sort(),['done','rejected']);
  assert.equal((await dpc('/v1/club-load/'+club)).data.inside,1);
  const winner=joined.find(result=>result.status==='done');
  const left=await submit(winner.member_id,'out');
  assert.equal(left.status,'done');
  assert.equal((await dpc('/v1/club-load/'+club)).data.inside,0);
  assert.ok(winner.timings.received<=winner.timings.started&&winner.timings.started<=winner.timings.finished&&winner.timings.finished<=winner.timings.delivered);
  for(const workers of [1,2,4]){
    const result=await dpc('/v1/compute',{body:{n:100000,workers}});
    assert.equal(result.status,200);
    assert.equal(result.data.workers,workers);
    assert.ok(result.data.error<1e-6);
  }
  save('entries',{joined:joined.map(item=>item.status),insideAfterExit:0,computeWorkers:[1,2,4]});
}
async function reports(){
  const refresh=await dpc('/v1/reports/main/refresh',{body:{size:600}});
  assert.equal(refresh.status,202);
  const report=await wait(async()=>{
    const got=(await dpc('/v1/reports/main')).data;
    assert.notEqual(got.status,'failed',JSON.stringify(got.result));
    return got.id===refresh.data.id&&got.status==='done'&&got;
  },240000);
  const reference=(await dpc('/v1/reports/main/reference')).data;
  assert.equal(reference.id,report.id);
  assert.deepEqual(reference.items,report.result.items);
  save('batch',{rows:report.result.size,groups:reference.items.length,share:report.result.hot_share,query_ms:report.result.query_ms});
}
async function stream(){
  // Use an isolated club key and fixture times above the current global watermark.
  const start=new Date(900000*Math.ceil(Date.now()/900000)).toISOString();
  const afterStart=new Date(Date.parse(start)+60*60000).toISOString();
  const baselineClub='baseline-'+run;
  const recoveryClub='recovery-'+run;
  compose('exec','-T','api','node','stream-fixture.mjs','baseline',start,baselineClub);
  const selected=(data,club)=>data.items.filter(item=>item.club_id===club);
  const baseline=await wait(async()=>{
    const wanted=selected((await dpc('/v1/panel')).data,baselineClub);
    return wanted.length===2&&wanted;
  },180000);
  const recentBatches=()=>compose('logs','--no-log-prefix','--tail','100','stream')
    .match(/stream.batch_committed id=\d+/g)?.at(-1);
  const previousBatch=recentBatches();
  const dataset=compose('exec','-T','api','node','stream-fixture.mjs','prefix',afterStart,recoveryClub);
  await wait(()=>{const latest=recentBatches();return latest&&latest!==previousBatch;},90000);
  compose('kill','-s','SIGKILL','stream');
  compose('up','-d','--no-deps','stream');
  compose('exec','-T','api','node','stream-fixture.mjs','finish',afterStart,recoveryClub);
  const recovered=await wait(async()=>{
    const wanted=selected((await dpc('/v1/panel')).data,recoveryClub);
    return wanted.length===2&&wanted;
  },180000);
  const expected=selected((await dpc('/v1/panel/batch')).data,recoveryClub);
  assert.deepEqual(recovered,expected);
  assert.deepEqual(recovered.map(({ins,outs})=>[ins,outs]),baseline.map(({ins,outs})=>[ins,outs]));
  save('stream',{dataset:JSON.parse(dataset),windows:recovered,restarted:true});
}
async function coordinator(){
  const current=await wait(async()=>(await dpc('/v1/coordinator')).data.owner&&(await dpc('/v1/coordinator')).data);
  const started=performance.now();
  compose('pause',current.owner);
  let paused=true;
  try{
    const next=await wait(async()=>{
      const value=(await dpc('/v1/coordinator')).data;
      return value.owner!==current.owner&&BigInt(value.generation)>BigInt(current.generation)&&value;
    },25000);
    const ms=performance.now()-started;
    compose('unpause',current.owner);
    paused=false;
    const history=await wait(async()=>{
      const value=(await dpc('/v1/history')).data.items;
      return value.some(row=>row.action==='stale'&&row.owner===current.owner&&row.generation===current.generation&&!row.accepted)&&value;
    });
    assert.ok(history.every(row=>!row.accepted||row.generation===row.current_generation));
    save('coordinator',{before:current,after:next,msFromPause:ms});
  }finally{if(paused)try{compose('unpause',current.owner);}catch{}}
}
const checks={web,reports,coordinator,entries,stream};
try{
  if(mode==='all')for(const check of Object.values(checks))await check();
  else{
    assert.ok(checks[mode],'Unknown check name');
    await checks[mode]();
  }
}finally{
  if(process.env.EVIDENCE_PATH)writeFileSync(process.env.EVIDENCE_PATH,JSON.stringify(results,null,2)+'\n');
}
