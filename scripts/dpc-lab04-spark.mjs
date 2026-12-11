import assert from 'node:assert/strict';
import {setTimeout as delay} from 'node:timers/promises';
const base=process.env.API_URL??'http://localhost:8080';
const token=process.env.SERVICE_TOKEN??'fitness-lab-token';
const common={size:Number(process.env.SPARK_ROWS??100000),salt:false,join:'shuffle',aqe:false,partitions:8,hot:30};
const profiles={baseline:{},salted:{salt:true},adaptive:{aqe:true},broadcast:{join:'broadcast'},partitions:{partitions:16}};
async function request(path,body){
  const response=await fetch(base+path,{method:body?'POST':'GET',headers:{Authorization:'Bearer '+token,'Content-Type':'application/json'},
    body:body?JSON.stringify(body):undefined});
  assert.ok(response.ok,await response.clone().text());
  return response.json();
}
for(const [name,config] of Object.entries(profiles)){
  const {id}=await request('/v1/reports/main/refresh',{...common,...config});
  const deadline=Date.now()+240000;
  let run;
  do {
    await delay(1000);
    run=await request('/v1/reports/main');
    assert.equal(run.id,id);
    assert.notEqual(run.status,'failed',run.result.reason);
  }while(run.status!=='done'&&Date.now()<deadline);
  assert.equal(run.status,'done');
  assert.deepEqual(run.result.items,(await request('/v1/reports/main/reference')).items);
  assert.equal((await request('/v1/reports/main/published')).id,id);
  console.log(JSON.stringify({name,...run.result,items:undefined}));
}
