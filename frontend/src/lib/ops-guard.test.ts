import assert from "node:assert/strict";
import { test } from "node:test";
import { refuseUnlessStaff } from "./ops-guard.ts";

const CLIENT = "http://client";
const webApi = (status: number, role = "staff") =>
  (async () => Response.json({ id: "u", name: "n", role }, { status })) as typeof fetch;
const ask = (headers: Record<string, string>, fetcher: typeof fetch, method = "POST") =>
  refuseUnlessStaff(new Request("http://client/api/ops/entries", { method, headers }), fetcher, CLIENT, "http://api");

test("without a cookie nobody is asked and the answer is 401", async () => {
  const never = (async () => assert.fail("the Web API must not be called")) as typeof fetch;
  assert.equal((await ask({}, never))?.status, 401);
});

test("a visitor gets 403", async () => {
  assert.equal((await ask({ cookie: "session=a" }, webApi(200, "user")))?.status, 403);
});

test("an ended session is a 401", async () => {
  assert.equal((await ask({ cookie: "session=a" }, webApi(401)))?.status, 401);
});

test("staff from our client go through", async () => {
  assert.equal(await ask({ cookie: "session=a", origin: CLIENT, "sec-fetch-site": "same-origin" }, webApi(200)), null);
});

test("a change asked for by another site is refused before the session is looked at", async () => {
  const never = (async () => assert.fail("the Web API must not be called")) as typeof fetch;
  assert.equal((await ask({ cookie: "session=a", origin: "http://evil" }, never))?.status, 403);
  assert.equal((await ask({ cookie: "session=a", "sec-fetch-site": "cross-site" }, never))?.status, 403);
});

test("an unreachable Web API closes the door", async () => {
  const down = (async () => {
    throw new TypeError("fetch failed");
  }) as typeof fetch;
  assert.equal((await ask({ cookie: "session=a" }, down))?.status, 502);
});
