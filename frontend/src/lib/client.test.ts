/** О1.7: the client against a stub transport. Run with `pnpm test` (Node's own test runner). */
import assert from "node:assert/strict";
import { test } from "node:test";
import { ApiError, createClient } from "./client.ts";
import { formatMoment, formatMoney } from "./format.ts";

const json = (body: unknown, status = 200, type = "application/json") =>
  new Response(JSON.stringify(body), { status, headers: { "content-type": type, "x-request-id": "req-1" } });

test("unknown extra fields of a response do not break the client", async () => {
  const client = createClient("http://api", async () =>
    json({ items: [{ id: "c1", title: "Йога", added_in_v9: { nested: true } }], another_new_field: 1 }),
  );
  const classes = await client.classes();
  assert.equal(classes[0].title, "Йога");
});

test("the list is read page by page until next_cursor is null", async () => {
  const pages: Record<string, unknown> = {
    "": { items: [{ id: "e3" }, { id: "e2" }], next_cursor: "p2" },
    p2: { items: [{ id: "e1" }], next_cursor: "p3" },
    p3: { items: [{ id: "e0" }], next_cursor: null },
  };
  const asked: string[] = [];
  const client = createClient("http://api", async (input) => {
    const cursor = new URL(String(input)).searchParams.get("cursor") ?? "";
    asked.push(cursor);
    return json(pages[cursor]);
  });
  const items = await client.allEnrollments(2);
  assert.deepEqual(
    items.map((e) => e.id),
    ["e3", "e2", "e1", "e0"],
  );
  assert.deepEqual(asked, ["", "p2", "p3"]);
});

test("Problem Details become an ApiError with the type and the request id", async () => {
  const client = createClient("http://api", async () =>
    json(
      { type: "https://fitclub.example/problems/class-full", title: "No free seats", status: 409, detail: "d" },
      409,
      "application/problem+json",
    ),
  );
  await assert.rejects(client.enrollOnce({ class_id: "c1" }, "key-12345678"), (error: unknown) => {
    assert.ok(error instanceof ApiError);
    assert.deepEqual(
      [error.status, error.slug, error.title, error.detail, error.requestId],
      [409, "class-full", "No free seats", "d", "req-1"],
    );
    return true;
  });
});

test("an HTML 502 of the proxy is an error, not a crash of the client", async () => {
  const client = createClient("http://api", async () => new Response("<html>Bad Gateway</html>", { status: 502 }));
  await assert.rejects(client.classes(), { status: 502, slug: "not-a-problem" });
});

test("a network failure is an error with a name", async () => {
  const client = createClient("http://api", async () => {
    throw new TypeError("fetch failed");
  });
  await assert.rejects(client.classes(), { status: 0, slug: "network" });
});

test("kopecks are formatted without floating point", () => {
  assert.equal(formatMoney({ amount_minor: 25000, currency: "UAH" }), "250,00 грн");
  assert.equal(formatMoney({ amount_minor: 5, currency: "UAH" }), "0,05 грн");
  assert.equal(formatMoney({ amount_minor: 0, currency: "UAH" }), "0,00 грн");
  assert.equal(formatMoney({ amount_minor: 123456789, currency: "UAH" }), "1234567,89 грн");
});

test("a moment is shown in the zone of the club, on both sides of a DST change", () => {
  assert.match(formatMoment("2026-10-24T15:00:00Z", "Europe/Kyiv"), /24\.10\.2026.*18:00/);
  assert.match(formatMoment("2026-10-25T16:00:00Z", "Europe/Kyiv"), /25\.10\.2026.*18:00/);
  assert.match(formatMoment("2026-12-31T22:30:00Z", "Europe/Kyiv"), /01\.01\.2027.*00:30/);
});

test("every request lets the browser attach the session cookie and none carries a user id", async () => {
  const sent: RequestInit[] = [];
  const client = createClient("http://api", async (_, init) => {
    sent.push(init ?? {});
    return json({ items: [], next_cursor: null });
  });
  await client.classes();
  await client.allEnrollments();
  await client.enrollOnce({ class_id: "c1" }, "key-12345678");
  await client.cancel("e1");
  await client.accept({ id: "e1", version: 2 });
  await client.closeClass("c1");
  assert.equal(sent.length, 6);
  for (const init of sent) {
    assert.equal(init.credentials, "include");
    assert.equal(new Headers(init.headers).has("x-user-id"), false);
    assert.equal(new Headers(init.headers).has("authorization"), false);
  }
});

test("logging out accepts an answer without a body", async () => {
  const client = createClient("http://api", async () => new Response(null, { status: 204 }));
  await client.logout();
});
