import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { setTimeout as delay } from 'node:timers/promises';
const host=process.env.DPC_API_URL??'http://localhost:8084';
const token=process.env.SERVICE_TOKEN??'fitness-lab-token';
const clients=Number(process.env.CLIENTS??48);
const seconds=Number(process.env.SECONDS??6);
const start=performance.now();
const end=start+seconds*1000;
const scenarios={accepted:0,throttled:0,other:0};
const samples=[];
const accepted=[];
const headers={Authorization:'Bearer '+token,'Content-Type':'application/json'};
const requests=Array.from({length:clients},async(_,index)=>{
  while(performance.now()<end){
    const entry_id=randomUUID();
    const response=await fetch(host+'/v1/entries',{method:'POST',headers,body:JSON.stringify({
      entry_id,member_id:['ana','max','ira','oleg'][index%4],club_id:'lab',event_time:new Date().toISOString(),direction:'out',
    })});
    if(response.status===202){scenarios.accepted++;accepted.push(entry_id);}
    else if(response.status===429){scenarios.throttled++;assert.equal(response.headers.get('retry-after'),'1');}
    else scenarios.other++;
    await response.text();
    await delay(80);
  }
});
const health=(async()=>{
  while(performance.now()<end){
    const sent=performance.now();
    const response=await fetch(host+'/health');
    assert.equal(response.status,200);
    await response.text();
    samples.push(performance.now()-sent);
    await delay(35);
  }
})();
await Promise.all([...requests,health]);
const metrics=await (await fetch(host+'/metrics',{headers})).json();
samples.sort((a,b)=>a-b);
const p95=samples[Math.ceil(samples.length*.95)-1];
console.log(JSON.stringify({clients,seconds,p95_health_ms:p95,health_samples:samples.length,...scenarios,metrics,
  total_elapsed_ms:performance.now()-start,first_accepted:accepted.slice(0,3)},null,2));
assert.ok(scenarios.throttled>0,'expected overload');
assert.ok(p95<=100,'health p95 exceeds 100 ms');
