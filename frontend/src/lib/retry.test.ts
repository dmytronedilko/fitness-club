/** О2.4: the retry policy against a stub transport, with a fake clock. */
import assert from "node:assert/strict";
import { test } from "node:test";
import { ApiError, createClient } from "./client.ts";
import { DEFAULT_POLICY, delayMs, OutcomeUnknownError, type RetryPolicy, withRetry } from "./retry.ts";

function fakePolicy(overrides: Partial<RetryPolicy> = {}) {
  let clock = 0;
  const pauses: number[] = [];
  const policy: RetryPolicy = {
    ...DEFAULT_POLICY,
    random: () => 0.5,
    now: () => clock,
    sleep: async (ms) => {
      pauses.push(ms);
      clock += ms;
    },
    ...overrides,
  };
  return { policy, pauses };
}

const problem = (status: number, slug: string, retryAfter?: number) =>
  new Response(JSON.stringify({ type: `https://x/problems/${slug}`, title: slug, status }), {
    status,
    headers: { "content-type": "application/problem+json", ...(retryAfter ? { "retry-after": String(retryAfter) } : {}) },
  });

function scripted(steps: Array<Response | "drop">) {
  const keys: string[] = [];
  let index = 0;
  const client = createClient("http://api", async (_input, init) => {
    keys.push(new Headers(init?.headers).get("idempotency-key") ?? "");
    const step = steps[Math.min(index++, steps.length - 1)];
    if (step === "drop") throw new TypeError("connection reset");
    return step.clone();
  });
  return { client, keys };
}

const created = () =>
  new Response(JSON.stringify({ id: "e1" }), { status: 201, headers: { "content-type": "application/json" } });

test("every attempt carries the same Idempotency-Key", async () => {
  const { client, keys } = scripted(["drop", problem(503, "database-timeout", 1), created()]);
  const { policy } = fakePolicy();
  const result = await withRetry(() => client.enrollOnce("u1", { class_id: "c1" }, "key-12345678"), undefined, policy);
  assert.equal(result.id, "e1");
  assert.deepEqual(keys, ["key-12345678", "key-12345678", "key-12345678"]);
});

test("the pause grows exponentially, is jittered and is capped", () => {
  const { policy } = fakePolicy();
  assert.deepEqual(
    [1, 2, 3, 4, 5, 6].map((n) => delayMs(n, null, policy)),
    [200, 400, 800, 1600, 2000, 2000],
  );
  assert.equal(delayMs(3, null, { ...policy, random: () => 0 }), 0);
  assert.equal(delayMs(3, null, { ...policy, random: () => 0.999 }), 1598);
});

test("the pause is never shorter than Retry-After", () => {
  const { policy } = fakePolicy();
  assert.equal(delayMs(1, 3, { ...policy, random: () => 0 }), 3000);
  assert.equal(delayMs(1, 3, policy), 3200);
});

test("attempts are limited, then the result is unknown", async () => {
  const { client, keys } = scripted(["drop"]);
  const { policy } = fakePolicy();
  await assert.rejects(
    withRetry(() => client.enrollOnce("u1", { class_id: "c1" }, "key-12345678"), undefined, policy),
    (error: unknown) => error instanceof OutcomeUnknownError && error.attempts === 5,
  );
  assert.equal(keys.length, 5);
});

test("the total waiting time is limited", async () => {
  const { client, keys } = scripted([problem(503, "database-timeout", 9)]);
  const { policy, pauses } = fakePolicy();
  await assert.rejects(
    withRetry(() => client.enrollOnce("u1", { class_id: "c1" }, "key-12345678"), undefined, policy),
    OutcomeUnknownError,
  );
  assert.equal(keys.length, 3);
  assert.ok(pauses.reduce((a, b) => a + b, 0) <= policy.budgetMs);
});

test("a refusal by a domain rule is not retried", async () => {
  const { client, keys } = scripted([problem(409, "class-full")]);
  const { policy } = fakePolicy();
  await assert.rejects(
    withRetry(() => client.enrollOnce("u1", { class_id: "c1" }, "key-12345678"), undefined, policy),
    (error: unknown) => error instanceof ApiError && error.slug === "class-full",
  );
  assert.equal(keys.length, 1);
});

test("409 'key in progress' is retried until the stored answer arrives", async () => {
  const { client, keys } = scripted([problem(409, "idempotency-key-in-progress", 1), created()]);
  const { policy } = fakePolicy();
  await withRetry(() => client.enrollOnce("u1", { class_id: "c1" }, "key-12345678"), undefined, policy);
  assert.equal(keys.length, 2);
});

test("only 429 answers mean nothing was done, so the result is not 'unknown'", async () => {
  const { client } = scripted([problem(429, "too-many-requests", 1)]);
  const { policy } = fakePolicy();
  await assert.rejects(
    withRetry(() => client.enrollOnce("u1", { class_id: "c1" }, "key-12345678"), undefined, policy),
    (error: unknown) => error instanceof ApiError && error.status === 429,
  );
});

test("a 429 after a lost response leaves the result unknown", async () => {
  const { client } = scripted(["drop", problem(429, "too-many-requests", 1)]);
  const { policy } = fakePolicy();
  await assert.rejects(
    withRetry(() => client.enrollOnce("u1", { class_id: "c1" }, "key-12345678"), undefined, policy),
    OutcomeUnknownError,
  );
});

test("a 500 is not retried and is reported as an unknown result", async () => {
  const { client, keys } = scripted([problem(500, "internal-error")]);
  const { policy } = fakePolicy();
  await assert.rejects(
    withRetry(() => client.enrollOnce("u1", { class_id: "c1" }, "key-12345678"), undefined, policy),
    OutcomeUnknownError,
  );
  assert.equal(keys.length, 1);
});
