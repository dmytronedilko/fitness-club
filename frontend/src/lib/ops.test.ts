import assert from "node:assert/strict";
import { test } from "node:test";
import { ApiError } from "./client.ts";
import { createOps, describe, type Entry } from "./ops.ts";

const entry = (state: Entry["state"], reason: string | null = null): Entry => ({
  id: "e1",
  member_id: "u-visitor1",
  club_id: "club-center",
  direction: "in",
  event_time: "2026-12-17T09:15:00Z",
  state,
  reason,
  timings: null,
});

const json = (body: unknown, status = 200) => Response.json(body, { status });
const body = { member_id: "u-visitor1", club_id: "club-center", direction: "in" as const };

test("a pass is followed until its final state", async () => {
  const answers = [json({ id: "e1", state: "queued" }, 202), json(entry("queued")), json(entry("processing")), json(entry("done"))];
  const paths: string[] = [];
  const ops = createOps(
    async (input) => {
      paths.push(String(input));
      return answers.shift()!;
    },
    async () => {},
  );
  const seen: string[] = [];
  const last = await ops.pass(body, (e) => seen.push(e.state));
  assert.equal(last.state, "done");
  assert.deepEqual(seen, ["queued", "processing", "done"]);
  assert.deepEqual(paths, ["/api/ops/entries", "/api/ops/entries/e1", "/api/ops/entries/e1", "/api/ops/entries/e1"]);
});

test("a full queue reaches the caller with Retry-After and is not retried", async () => {
  let calls = 0;
  const ops = createOps(async () => {
    calls++;
    return new Response(JSON.stringify({ type: "https://x/problems/queue-full", title: "The queue is full", status: 429 }), {
      status: 429,
      headers: { "content-type": "application/problem+json", "retry-after": "4" },
    });
  });
  await assert.rejects(ops.pass(body, () => {}), (error: unknown) => {
    assert.ok(error instanceof ApiError);
    assert.equal(error.slug, "queue-full");
    assert.equal(error.retryAfter, 4);
    return true;
  });
  assert.equal(calls, 1);
});

test("the browser never sends a token", async () => {
  const headers: HeadersInit[] = [];
  const answers = [json({ id: "e1", state: "queued" }, 202), json(entry("done"))];
  const ops = createOps(async (_, init) => {
    headers.push(init?.headers ?? {});
    return answers.shift()!;
  });
  await ops.pass(body, () => {});
  for (const h of headers) assert.equal(new Headers(h).has("authorization"), false);
});

test("every final state has a sentence", () => {
  assert.match(describe(entry("done")), /Проходьте/);
  assert.match(describe(entry("rejected", "club-full")), /зал заповнений/);
  assert.match(describe(entry("failed", "service-restarted")), /перезапускався/);
});

test("the forecast routes go through the handlers of this application", async () => {
  const calls: { path: string; method?: string; body?: string }[] = [];
  const ops = createOps(async (input, init) => {
    calls.push({ path: String(input), method: init?.method, body: init?.body as string | undefined });
    return json({ id: "j1", state: "done", active_parts: 0, result: null });
  });
  await ops.forecast(0, 16);
  await ops.stays("ledger");
  await ops.noShows(30);
  assert.deepEqual(
    calls.map((c) => [c.method ?? "GET", c.path]),
    [["POST", "/api/ops/forecast"], ["GET", "/api/ops/histogram?source=ledger"], ["POST", "/api/ops/no-shows"]],
  );
  assert.deepEqual(JSON.parse(calls[0].body!), { a: 0, b: 16 });
  assert.deepEqual(JSON.parse(calls[2].body!), { horizon_days: 30 });
});
