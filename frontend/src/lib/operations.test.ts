/** О4.5: the client waits for a long operation as the server asks, against a stub transport with a fake clock. */
import assert from "node:assert/strict";
import { test } from "node:test";
import { ApiError, createClient, type Observed, type Operation } from "./client.ts";
import { DEFAULT_WAIT, OperationStillRunning, pauseMs, type WaitPolicy, waitForOperation } from "./operations.ts";

const operation = (state: Operation["state"], version: number): Operation => ({
  id: "op1",
  kind: "visit-charge",
  enrollment_id: "e1",
  state,
  version,
  result: state === "succeeded" ? { effect_id: "f1", class_credits_left: 4 } : null,
  reason: state === "failed" ? "абонемент вичерпано" : null,
  created_at: "2026-01-01T10:00:00Z",
  updated_at: "2026-01-01T10:00:00Z",
});

function clock(overrides: Partial<WaitPolicy> = {}) {
  let now = 0;
  const pauses: number[] = [];
  const policy: WaitPolicy = {
    ...DEFAULT_WAIT,
    now: () => now,
    sleep: async (ms) => {
      pauses.push(ms);
      now += ms;
    },
    ...overrides,
  };
  return { policy, pauses };
}

const observed = (state: Operation["state"], version: number, retryAfter: number | null): Observed => ({
  operation: operation(state, version),
  retryAfter,
});

test("the pause is Retry-After, kept between one second and ten", () => {
  assert.equal(pauseMs(2, DEFAULT_WAIT), 2000);
  assert.equal(pauseMs(0, DEFAULT_WAIT), 1000);
  assert.equal(pauseMs(120, DEFAULT_WAIT), 10_000);
  assert.equal(pauseMs(null, DEFAULT_WAIT), 2000);
});

test("it asks again after the time the server said and stops at the final state", async () => {
  const { policy, pauses } = clock();
  const answers = [observed("running", 2, 3), observed("succeeded", 3, null)];
  const asked: string[] = [];
  const seen: string[] = [];
  const result = await waitForOperation(
    observed("pending", 1, 2),
    async (id) => {
      asked.push(id);
      return answers.shift()!;
    },
    (o) => seen.push(o.state),
    policy,
  );
  assert.equal(result.state, "succeeded");
  assert.deepEqual(pauses, [2000, 3000]);
  assert.deepEqual(asked, ["op1", "op1"]);
  assert.deepEqual(seen, ["pending", "running", "succeeded"]);
});

test("a refusal by the system is a final state, not an error", async () => {
  const { policy } = clock();
  const result = await waitForOperation(observed("pending", 1, 1), async () => observed("failed", 2, null), undefined, policy);
  assert.equal(result.state, "failed");
  assert.equal(result.reason, "абонемент вичерпано");
});

test("one lost answer does not end the wait, too many do", async () => {
  const { policy } = clock();
  let calls = 0;
  const flaky = async (): Promise<Observed> => {
    if (++calls === 1) throw new ApiError(0, "network", "Server is unreachable", null, null);
    return observed("succeeded", 3, null);
  };
  assert.equal((await waitForOperation(observed("running", 2, 1), flaky, undefined, policy)).state, "succeeded");
  const dead = async (): Promise<Observed> => {
    throw new ApiError(503, "database-timeout", "x", null, null);
  };
  await assert.rejects(waitForOperation(observed("running", 2, 1), dead, undefined, clock().policy), ApiError);
});

test("an answer such as 404 is not retried", async () => {
  const { policy } = clock();
  let calls = 0;
  const gone = async (): Promise<Observed> => {
    calls++;
    throw new ApiError(404, "operation-not-found", "x", null, null);
  };
  await assert.rejects(waitForOperation(observed("running", 2, 1), gone, undefined, policy), ApiError);
  assert.equal(calls, 1);
});

test("when the time is over the operation is reported as still running", async () => {
  const { policy } = clock({ budgetMs: 5000 });
  await assert.rejects(
    waitForOperation(observed("pending", 1, 2), async () => observed("running", 2, 2), undefined, policy),
    OperationStillRunning,
  );
});

test("the client reads Retry-After of a 202 and sends the Idempotency-Key", async () => {
  let key = "";
  const client = createClient("http://api", async (_input, init) => {
    key = new Headers(init?.headers).get("idempotency-key") ?? "";
    return new Response(JSON.stringify(operation("pending", 1)), {
      status: 202,
      headers: { "content-type": "application/json", "retry-after": "2", location: "/v1/operations/op1" },
    });
  });
  const started = await client.startVisit("e1", "key-12345678");
  assert.equal(started.retryAfter, 2);
  assert.equal(started.operation.id, "op1");
  assert.equal(key, "key-12345678");
});
