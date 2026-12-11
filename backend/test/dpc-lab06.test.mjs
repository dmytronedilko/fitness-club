import assert from 'node:assert/strict';
import {test} from 'node:test';
import {verifyHistory} from '../../scripts/dpc-lab06-history.mjs';
const register={seq:'1',action:'register',accepted:true,owner:'a',generation:'10',current_generation:'10',
  invocation_at:'2026-01-01T00:00:00Z',at:'2026-01-01T00:00:01Z',caller_clock:'1',logical_time:'2'};
const write={...register,seq:'2',action:'assign',assigned_id:'effect-id',
  invocation_at:'2026-01-01T00:00:01Z',at:'2026-01-01T00:00:02Z',caller_clock:'3',logical_time:'4'};
test('fence history accepts a valid database order and rejects a stale accepted write',()=>{
  assert.equal(verifyHistory([write,register]).generation,'10');
  assert.throws(()=>verifyHistory([register,{...write,owner:'b',generation:'9'}]));
});
test('fence history rejects a witness that reverses completed-before-started operations',()=>{
  assert.throws(()=>verifyHistory([
    {...register,invocation_at:'2026-01-01T00:00:10Z',at:'2026-01-01T00:00:11Z'},
    write,
  ]),/real-time/);
});
