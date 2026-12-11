import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { writeFileSync } from 'node:fs';
import { setTimeout as delay } from 'node:timers/promises';

const host=process.env.API_URL??'http://localhost:8080';
const a='http://localhost:8082',b='http://localhost:8083';
const labToken=process.env.SERVICE_TOKEN??'fitness-lab-token';
const arm=name=>writeFileSync(new URL('../runtime/faults/'+name,import.meta.url),'');
async function call(path,{base=host,token,key,body,method=body===undefined?'GET':'POST'}={}){
  const headers={'Content-Type':'application/json'};
  if(token)headers.Authorization='Bearer '+token;
  if(key)headers['Idempotency-Key']=key;
  const response=await fetch(base+path,{method,headers,body:body===undefined?undefined:JSON.stringify(body),
    signal:AbortSignal.timeout(10000)});
  return {status:response.status,location:response.headers.get('Location'),data:await response.json().catch(()=>null)};
}
async function wait(work,timeout=60000){
  const deadline=Date.now()+timeout;
  do {
    try{const result=await work();if(result)return result;}catch{}
    await delay(350);
  }while(Date.now()<deadline);
  throw new Error('Expected state was not reached before deadline');
}
const login=await call('/v1/auth/login',{body:{login:'oleg',password:'fitness-demo'}});
assert.equal(login.status,200);
const token=login.data.token;
const key=randomUUID();
const body={class_id:'mobility'};
arm('after_commit_before_response');
let lost=false;
try{
  const result=await call('/v1/enrollments',{base:a,token,key,body});
  lost=result.status>=500;
}catch{lost=true;}
assert.ok(lost,'expected app-a HTTP response to be lost after commit');
const replay=await call('/v1/enrollments',{base:b,token,key,body});
assert.equal(replay.status,201);
assert.equal((await call('/v1/enrollments',{token})).data.items.filter(row=>row.class_id===body.class_id&&row.status==='enrolled').length,1);
console.log(JSON.stringify({fault:'after_commit_before_response',replayed:replay.data.id}));
arm('publisher_before_send');
arm('after_external_before_commit');
const submitted=await call('/v1/enrollments/'+replay.data.id+'/visits',{token,key:randomUUID(),body:{}});
assert.equal(submitted.status,202);
const finished=await wait(async()=>{
  const result=await call(submitted.location,{token});
  return ['succeeded','failed'].includes(result.data?.status)&&result.data;
});
assert.equal(finished.status,'succeeded',JSON.stringify(finished));
const effects=await call('/effects',{base:'http://localhost:8091'});
assert.equal(effects.data.items.filter(({key})=>key===finished.id).length,1);
console.log(JSON.stringify({faults:['publisher_before_send','after_external_before_commit'],effect_count:1}));
arm('after_effect_before_ack');
const entry_id=randomUUID();
const entry=await call('/v1/entries',{token:labToken,key:entry_id,body:{
  entry_id,member_id:'oleg',club_id:'lab',direction:'in',event_time:new Date().toISOString(),
}});
assert.equal(entry.status,202);
const result=await wait(async()=>{
  const got=await call('/v1/entries/'+entry_id,{token:labToken});
  return ['done','rejected','failed'].includes(got.data?.status)&&got.data;
});
assert.equal(result.status,'done',JSON.stringify(result));
const repeated=await call('/internal/effects/'+entry_id,{base:'http://localhost:8084',token:labToken,body:{}});
assert.deepEqual(repeated.data,result.result);
const out=randomUUID();
const exit=await call('/v1/entries',{token:labToken,key:out,body:{
  entry_id:out,member_id:'oleg',club_id:'lab',direction:'out',event_time:new Date().toISOString(),
}});
assert.equal(exit.status,202);
await wait(async()=> (await call('/v1/entries/'+out,{token:labToken})).data?.status==='done');
console.log(JSON.stringify({fault:'after_effect_before_ack',status:result.status,stable_effect:repeated.data}));
