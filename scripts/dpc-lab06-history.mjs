import assert from 'node:assert/strict';
import { pathToFileURL } from 'node:url';

export function verifyHistory(history) {
  const ordered=[...history].sort((a,b)=>BigInt(a.seq)<BigInt(b.seq)?-1:1);
  let generation=0n, effectiveOwner=null, lastClock=0n, lastInvocation=0, lastSeq=0n;
  for(const operation of ordered){
    const invocation=Date.parse(operation.invocation_at);
    const completion=Date.parse(operation.at);
    // If a previous operation started after this operation had already
    // returned, its preceding position cannot be a valid linearization.
    assert.ok(Number.isFinite(invocation)&&Number.isFinite(completion));
    assert.ok(invocation<=completion&&completion>=lastInvocation,'real-time order violated');
    lastInvocation=Math.max(lastInvocation,invocation);
    const clock=BigInt(operation.logical_time);
    const sequence=BigInt(operation.seq);
    assert.ok(sequence>lastSeq&&clock>lastClock&&clock>BigInt(operation.caller_clock??0),'clock order violated');
    lastSeq=sequence;
    lastClock=clock;
    const expected=BigInt(operation.generation);
    if(operation.action==='register'){
      assert.ok(operation.accepted&&expected>generation);
      generation=expected;
      effectiveOwner=operation.owner;
    }else{
      assert.ok(['assign','stale'].includes(operation.action),'unknown resource operation');
      assert.equal(operation.accepted,expected===generation&&effectiveOwner===operation.owner);
      assert.equal(Boolean(operation.assigned_id),operation.action==='assign');
    }
    assert.equal(BigInt(operation.current_generation),generation);
  }
  return {count:ordered.length,generation:generation.toString(),owner:effectiveOwner,clock:lastClock.toString()};
}
if(process.argv[1]&&import.meta.url===pathToFileURL(process.argv[1]).href){
  const response=await fetch((process.env.API_URL??'http://localhost:8080')+'/v1/history',{
    headers:{Authorization:'Bearer '+(process.env.SERVICE_TOKEN??'fitness-lab-token')},
  });
  assert.ok(response.ok);
  console.log(JSON.stringify(verifyHistory((await response.json()).items)));
}
