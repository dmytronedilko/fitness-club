import assert from "node:assert/strict";
import { test } from "node:test";
import { ApiError } from "./client.ts";
import { createOps, describe, trainerTotals, type Entry, type Report, type ReportRow } from "./ops.ts";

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

const row = (trainer_id: string, hour: number, visits: number, total_minutes: number): ReportRow => ({
  trainer_id,
  trainer_name: `Тренер ${trainer_id}`,
  hour,
  visits,
  total_minutes,
  avg_minutes: total_minutes / visits,
});

test("totals per trainer add visits and minutes, they do not average averages", () => {
  const totals = trainerTotals([row("t1", 8, 1, 90), row("t1", 9, 3, 90), row("t2", 8, 10, 600)]);
  assert.deepEqual(
    totals.map((t) => [t.trainer_id, t.visits, t.hours]),
    [
      ["t2", 10, 10],
      ["t1", 4, 3],
    ],
  );
});

test("a report job is followed until it is done and the previous report stays readable meanwhile", async () => {
  const report = (state: string, run = "r2"): Report => ({
    job: { run, state: state as Report["job"]["state"] },
    report: { run: "r1" },
    rows: [],
  });
  const answers = [json({ job: { run: "r2", state: "running" } }, 202), json(report("running")), json(report("done"))];
  const paths: string[] = [];
  const ops = createOps(
    async (input, init) => {
      paths.push(`${init?.method ?? "GET"} ${String(input)}`);
      return answers.shift()!;
    },
    async () => {},
  );
  const seen: string[] = [];
  const last = await ops.refreshReport((r) => seen.push(`${r.job.state}:${r.report?.run}`));
  assert.equal(last.job.state, "done");
  assert.deepEqual(seen, ["running:r1", "done:r1"]);
  assert.deepEqual(paths, ["POST /api/ops/reports/refresh", "GET /api/ops/reports", "GET /api/ops/reports"]);
});
