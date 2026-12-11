import assert from 'node:assert/strict';
import {test} from 'node:test';
import {cloudEvent,domainEvent,traceFor} from '../events.mjs';

test('CloudEvents encoding retains original identity and legacy consumers can normalize both versions',()=>{
  const trace=traceFor('00-4bf92f3577b34da6a3ce929d0e0e4736-1234567890abcdef-01');
  const event={id:'event',type:'visit.requested',entity_id:'operation',version:1,
    event_time:'2026-01-01T12:00:00Z',traceparent:trace.traceparent,data:{enrollment_id:'record'}};
  assert.deepEqual(domainEvent(cloudEvent(event)),event);
  assert.equal(domainEvent(event),event);
  assert.ok(trace.traceparent.startsWith('00-4bf92f3577b34da6a3ce929d0e0e4736-'));
});
