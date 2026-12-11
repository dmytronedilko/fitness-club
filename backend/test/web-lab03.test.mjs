import assert from 'node:assert/strict';
import { test } from 'node:test';
import { signSession,verifySession } from '../jwt.mjs';
test('session JWT validates the signing key and expires at the exact boundary',()=>{
  const key='private-test-key-at-least-32-characters';
  const token=signSession('ana',key);
  const claims=verifySession(token,key);
  assert.equal(claims.sub,'ana');
  assert.equal(verifySession(token,key,claims.exp),null);
  assert.equal(verifySession(token,key+'wrong'),null);
});
