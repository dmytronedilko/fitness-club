/** О5.3, О5.4: the rules of the live client against a fake socket, a fake feed and a fake clock. */
import assert from "node:assert/strict";
import { test } from "node:test";
import { LiveFeed, type LiveApi, type LiveSocket, type Notification, type Page, type Timers } from "./live.ts";

const note = (pos: number): Notification => ({ pos, kind: "seat.offered", payload: { n: pos }, created_at: "2026-01-01T10:00:00Z" });

class FakeSocket implements LiveSocket {
  onopen: (() => void) | null = null;
  onmessage: ((data: string) => void) | null = null;
  onclose: ((code: number) => void) | null = null;
  closedWith: number | null = null;
  close(code = 1000) {
    this.closedWith = code;
  }
  open(heartbeat = 15) {
    this.onopen?.();
    this.send({ type: "hello", gateway: "gateway-a", heartbeat_s: heartbeat });
  }
  send(frame: object) {
    this.onmessage?.(JSON.stringify(frame));
  }
  push(pos: number) {
    this.send({ type: "notification", ...note(pos) });
  }
  drop(code = 1006) {
    this.onclose?.(code);
  }
}

class FakeApi implements LiveApi {
  feed: Notification[] = [];
  purged = 0;
  calls: string[] = [];
  onHeadRead: (() => void) | null = null;
  tickets = 0;
  async ticket() {
    this.tickets++;
    return `t${this.tickets}`;
  }
  async head() {
    this.calls.push("head");
    const head = this.feed.length;
    this.onHeadRead?.();
    return head;
  }
  async page(after: number | null, limit = 50): Promise<Page> {
    this.calls.push(`page:${after}`);
    const head = this.feed.length;
    if (after === null) return { items: this.feed.slice(-limit), head, has_more: false };
    if (after < this.purged) throw Object.assign(new Error("gone"), { status: 410 });
    const rest = this.feed.filter((n) => n.pos > after);
    return { items: rest.slice(0, limit), head, has_more: rest.length > limit };
  }
  add(...positions: number[]) {
    positions.forEach((p) => this.feed.push(note(p)));
  }
}

function setup(api = new FakeApi()) {
  const sockets: FakeSocket[] = [];
  const scheduled: { ms: number; run: () => void; live: boolean }[] = [];
  const timers: Timers = {
    after(ms, run) {
      const entry = { ms, run, live: true };
      scheduled.push(entry);
      return () => {
        entry.live = false;
      };
    },
  };
  const feed = new LiveFeed(api, {
    open: () => {
      const s = new FakeSocket();
      sockets.push(s);
      return s;
    },
    timers,
    backoff: (attempt) => 1000 * (attempt + 1),
  });
  return { api, feed, sockets, scheduled, last: () => sockets[sockets.length - 1] };
}

const settle = () => new Promise<void>((resolve) => setTimeout(resolve, 5));
const positions = (feed: LiveFeed) => feed.items.map((n) => n.pos);

test("subscribes first, then reads the head and the history, then applies the buffer without repeats", async () => {
  const { api, feed, last } = setup();
  api.add(1, 2);
  await feed.start();
  const socket = last();
  // frames come before the history is read: they only wait in the buffer
  socket.onmessage?.(JSON.stringify({ type: "hello", heartbeat_s: 15 }));
  socket.push(2);
  socket.push(3);
  api.add(3);
  socket.onopen?.();
  await settle();
  assert.deepEqual(positions(feed), [1, 2, 3]);
  assert.equal(feed.state, "live");
  assert.equal(feed.stats.repeatsDropped, 2); // 2 and 3 were in the history and in the buffer
  assert.equal(api.calls[0], "head");
});

test("a notification made between the subscription and the head is applied once", async () => {
  const { api, feed, last } = setup();
  await feed.start();
  api.add(1); // committed after the subscription, before the head is read
  last().push(1);
  last().open();
  await settle();
  assert.deepEqual(positions(feed), [1]);
});

test("a notification made after the head was read comes from the buffer", async () => {
  const { api, feed, last } = setup();
  api.add(1);
  await feed.start();
  api.onHeadRead = () => {
    api.add(2);
    last().push(2);
  };
  last().open();
  await settle();
  assert.deepEqual(positions(feed), [1, 2]);
});

test("a position that skips one is a gap: it is read from the feed, not guessed", async () => {
  const { api, feed, last } = setup();
  await feed.start();
  last().open();
  await settle();
  api.add(1, 2, 3);
  last().push(1);
  last().push(3); // 2 was lost
  await settle();
  assert.deepEqual(positions(feed), [1, 2, 3]);
  assert.equal(feed.stats.gapsRead, 1);
});

test("a repeated frame is not applied twice", async () => {
  const { api, feed, last } = setup();
  await feed.start();
  last().open();
  await settle();
  api.add(1);
  last().push(1);
  last().push(1);
  await settle();
  assert.deepEqual(positions(feed), [1]);
  assert.equal(feed.stats.repeatsDropped, 1);
});

test("after a disconnect it connects again and continues from the last applied position", async () => {
  const { api, feed, last, scheduled, sockets } = setup();
  await feed.start();
  last().open();
  await settle();
  api.add(1);
  last().push(1);
  await settle();
  last().drop(1006);
  assert.equal(feed.state, "waiting");
  api.add(2, 3, 4); // came while the connection was down
  api.calls.length = 0;
  scheduled.filter((s) => s.live && s.ms === 1000)[0].run();
  await settle();
  last().open();
  await settle();
  assert.equal(sockets.length, 2);
  assert.deepEqual(positions(feed), [1, 2, 3, 4]);
  assert.ok(api.calls.includes("page:1"));
  assert.equal(feed.state, "live");
});

test("1008 means the session ended: it does not reconnect", async () => {
  const { feed, last, scheduled, sockets } = setup();
  await feed.start();
  last().open();
  await settle();
  last().drop(1008);
  assert.equal(feed.state, "ended");
  assert.equal(scheduled.filter((s) => s.live && s.ms >= 1000).length, 0);
  assert.equal(sockets.length, 1);
});

test("1013 (too slow) reconnects and the missed notifications come from the history", async () => {
  const { api, feed, last, scheduled } = setup();
  await feed.start();
  last().open();
  await settle();
  api.add(1, 2, 3);
  last().drop(1013);
  scheduled.filter((s) => s.live)[0].run();
  await settle();
  last().open();
  await settle();
  assert.deepEqual(positions(feed), [1, 2, 3]);
});

test("a stale cursor (410) is answered by the current state, and the client goes on", async () => {
  const { api, feed, last, scheduled } = setup();
  await feed.start();
  last().open();
  await settle();
  api.add(1, 2);
  last().push(1);
  last().push(2);
  await settle();
  last().drop(1006);
  api.add(3, 4, 5, 6);
  api.purged = 3; // positions up to 3 are not kept any more
  scheduled.filter((s) => s.live)[0].run();
  await settle();
  last().open();
  await settle();
  assert.equal(feed.stats.resets, 1);
  assert.equal(feed.applied, 6);
  assert.deepEqual(positions(feed), [1, 2, 3, 4, 5, 6]); // the newest page replaces the old state
  last().push(7);
  api.add(7);
  await settle();
  assert.equal(feed.applied, 7);
});

test("a silent connection is closed and replaced: nothing for 2.5 heartbeats", async () => {
  const { feed, last, scheduled, sockets } = setup();
  await feed.start();
  last().open(10);
  await settle();
  const watchdog = scheduled.filter((s) => s.live && s.ms === 25_000);
  assert.equal(watchdog.length, 1);
  watchdog[0].run();
  assert.equal(sockets[0].closedWith, 4000);
  assert.equal(feed.state, "waiting");
});

test("a heartbeat renews the watchdog", async () => {
  const { feed, last, scheduled } = setup();
  await feed.start();
  last().open(10);
  await settle();
  const first = scheduled.filter((s) => s.ms === 25_000)[0];
  last().send({ type: "heartbeat", t: "2026-01-01T10:00:00Z" });
  assert.equal(first.live, false);
  assert.equal(scheduled.filter((s) => s.live && s.ms === 25_000).length, 1);
});

test("stop closes the socket and does not reconnect", async () => {
  const { feed, last, scheduled } = setup();
  await feed.start();
  last().open();
  await settle();
  const socket = last();
  feed.stop();
  assert.equal(socket.closedWith, 1000);
  socket.drop(1000);
  assert.equal(scheduled.filter((s) => s.live && s.ms >= 1000 && s.ms < 25_000).length, 0);
});
