import assert from 'node:assert/strict';
import { verificationPool } from '../backend/verification.mjs';

const count=80, workers=4, capacity=8;
for(const mode of ['async','threads','processes']){
  const pool=verificationPool(mode,workers);
  let area=0,last=performance.now(),pending=0,active=0,totalLatency=0,completed=0,rejected=0;
  const start=last, queued=[];
  function sample(){
    const now=performance.now();
    area+=(now-last)*(pending+active);
    last=now;
    return now;
  }
  const run=record=>{
    sample();
    active++;
    return pool.run(record.duration).then(()=>{
      totalLatency+=sample()-record.at;
      completed++;
      active--;
      if(queued.length){
        pending--;
        run(queued.shift()).catch(record.reject);
      }
      record.resolve();
    },record.reject);
  };
  try{
    await Promise.all(Array.from({length:count},(_,index)=>new Promise((resolve,reject)=>{
      const at=sample();
      const item={resolve,reject,at,duration:100+(index*13)%301};
      if(active<workers)void run(item);
      else if(pending<capacity){pending++;queued.push(item);}
      else{rejected++;resolve();}
    })));
    const elapsed=sample()-start;
    const lambda=completed/elapsed, averageLatency=totalLatency/completed;
    assert.equal(completed+rejected,count);
    assert.ok(Math.abs(area/elapsed-lambda*averageLatency)<0.02);
    console.log(JSON.stringify({mode,count,workers,capacity,completed,rejected,elapsed_ms:elapsed,
      average_in_system:area/elapsed,throughput_per_second:lambda*1000,average_latency_ms:averageLatency,
      little_law_estimate:lambda*averageLatency}));
  }finally{await pool.close();}
}
