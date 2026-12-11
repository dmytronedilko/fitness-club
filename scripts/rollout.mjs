import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { readFileSync } from 'node:fs';
import { randomUUID } from 'node:crypto';
import { setTimeout as delay } from 'node:timers/promises';

const base=process.env.API_URL??'http://localhost:8080';
const fixture=JSON.parse(readFileSync(new URL('legacy-client.json',import.meta.url)));
const started=performance.now();
const statusCounts={};
let stopped=false;
const response=await fetch(base+'/v1/auth/login',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({login:'oleg',password:'fitness-demo'})});
assert.equal(response.status,200);
const {token}=await response.json();
const headers={Authorization:'Bearer '+token,'Content-Type':'application/json'};
const count=status=>{statusCounts[status]=(statusCounts[status]??0)+1;};
async function legacyRequest(){
  const result=await fetch(base+'/v1/enrollments',{method:'POST',headers:{...headers,'Idempotency-Key':randomUUID()},body:JSON.stringify(fixture.create)});
  const data=await result.json();
  if(result.status===201){
    assert.equal(data.seats,fixture.expects.seats);
    assert.equal(data.partner_id,fixture.expects.partner_id);
    const cancelled=await fetch(base+'/v1/enrollments/'+data.id+'/cancel',{method:'POST',headers,body:'{}'});
    assert.equal(cancelled.status,200);
  }else{
    assert.equal(result.status,409);
  }
}
await legacyRequest();
const traffic=Promise.all(Array.from({length:4},async()=>{
  while(!stopped){
    try{
      const response=await fetch(base+'/v1/classes',{signal:AbortSignal.timeout(2500)});
      count(response.status);
      await response.text();
    }catch{count('transport_failure');}
    await delay(25);
  }
}));
function replace(service){
  return new Promise((resolve,reject)=>{
    const process=spawn('docker',['compose','up','-d','--no-deps','--force-recreate',service],{stdio:'inherit'});
    process.on('error',reject);
    process.on('exit',code=>code===0?resolve():reject(new Error('recreate '+service+' failed')));
  });
}
try{
  for(const service of ['app-a','app-b']){
    await replace(service);
    const direct=service==='app-a'?'http://localhost:8082':'http://localhost:8083';
    const deadline=performance.now()+30000;
    let ready=false;
    while(performance.now()<deadline&&!ready){
      try{ready=(await fetch(direct+'/ready',{signal:AbortSignal.timeout(1000)})).ok;}catch{}
      if(!ready)await delay(350);
    }
    assert.ok(ready,service+' did not become ready');
    await delay(4500);
  }
  await legacyRequest();
}finally{
  stopped=true;
  await traffic;
}
const total=Object.values(statusCounts).reduce((sum,count)=>sum+count,0);
const failures=Object.entries(statusCounts).filter(([status])=>status==='transport_failure'||Number(status)>=500).reduce((sum,[,count])=>sum+count,0);
console.log(JSON.stringify({statusCounts,total,failures,runtime_ms:performance.now()-started,failure_share:failures/total},null,2));
assert.ok(total>0&&failures/total<=0.005);
