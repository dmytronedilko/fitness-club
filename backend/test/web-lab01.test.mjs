import assert from 'node:assert/strict';
import { test } from 'node:test';
import { bookingIsOpen, clubDate, traceContext } from '../rules.mjs';

test('booking closes at the exact start instant', () => {
  const slot = { starts_at: '2026-09-28T10:00:00Z', cancelled: false };
  const atStart = Date.parse('2026-09-28T13:00:00+03:00');
  assert.equal(bookingIsOpen(slot, atStart - 1), true);
  assert.equal(bookingIsOpen(slot, atStart), false);
  assert.equal(bookingIsOpen({ ...slot, cancelled: true }, atStart - 1), false);
});

test('calendar date changes at midnight in the club zone, including seasonal offsets', () => {
  assert.equal(clubDate(new Date('2026-07-01T20:59:59.999Z'), 'Europe/Kyiv'), '2026-07-01');
  assert.equal(clubDate(new Date('2026-07-01T21:00:00.000Z'), 'Europe/Kyiv'), '2026-07-02');
  assert.equal(clubDate(new Date('2026-12-01T21:59:59.999Z'), 'Europe/Kyiv'), '2026-12-01');
  assert.equal(clubDate(new Date('2026-12-01T22:00:00.000Z'), 'Europe/Kyiv'), '2026-12-02');
});

test('W3C Trace Context prohibits all-zero trace and parent identifiers', () => {
  assert.equal(traceContext('00-00000000000000000000000000000000-1234567890abcdef-01'), null);
  assert.equal(traceContext('00-4bf92f3577b34da6a3ce929d0e0e4736-0000000000000000-01'), null);
  assert.equal(traceContext('00-4bf92f3577b34da6a3ce929d0e0e4736-1234567890abcdef-01').traceId,
    '4bf92f3577b34da6a3ce929d0e0e4736');
});
