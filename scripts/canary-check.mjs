import assert from 'node:assert/strict';

const url=process.env.API_URL??'http://localhost:8080';
const count=200;
const cohorts={stable:0,experimental:0};
for(let start=0;start<count;start+=20){
  await Promise.all(Array.from({length:20},async()=>{
    const response=await fetch(url+'/v1/classes');
    assert.equal(response.status,200);
    const cohort=response.headers.get('X-Release-Cohort');
    assert.ok(Object.hasOwn(cohorts,cohort));
    cohorts[cohort]++;
    assert.ok(Array.isArray((await response.json()).items));
  }));
}
assert.ok(cohorts.experimental>0&&cohorts.stable>cohorts.experimental);
console.log(JSON.stringify({requests:count,cohorts,canary_share:cohorts.experimental/count}));
