/**
 * Client of the live channel (Web lab 5, О5.4). The rules are the same as in the Python reference client:
 * subscribe first and only buffer, read the head and the history up to it, apply the buffer without repeats, then
 * apply a frame only when its position is exactly one above the last applied; a larger one is a gap, which is read
 * from the feed. After a disconnect the same steps are repeated from the last applied position.
 * The class knows nothing about the browser: the socket, the API and the timers are given to it.
 */

export type Notification = {
  pos: number;
  kind: string;
  payload: Record<string, unknown>;
  created_at: string;
};
export type Page = { items: Notification[]; head: number; has_more: boolean };

export interface LiveApi {
  ticket(): Promise<string>;
  head(): Promise<number>;
  /** Without `after` the newest page; a stale `after` rejects with an error that has status 410. */
  page(after: number | null, limit?: number): Promise<Page>;
}

export interface LiveSocket {
  onopen: (() => void) | null;
  onmessage: ((data: string) => void) | null;
  onclose: ((code: number) => void) | null;
  close(code?: number): void;
}

export type Timers = { after(ms: number, run: () => void): () => void };
export type LiveState = "connecting" | "live" | "waiting" | "ended";

export const realTimers: Timers = {
  after(ms, run) {
    const id = setTimeout(run, ms);
    return () => clearTimeout(id);
  },
};

export type LiveOptions = {
  open: (ticket: string) => LiveSocket;
  timers?: Timers;
  /** Pause before the nth attempt to reconnect, in ms. */
  backoff?: (attempt: number) => number;
  /** A connection that sends nothing for this many heartbeats is considered dead. */
  silentHeartbeats?: number;
};

const CLOSE_POLICY = 1008; // the session ended: do not come back

export const defaultBackoff = (attempt: number) => Math.min(15_000, 1000 * 2 ** attempt) * (0.75 + Math.random() * 0.5);

const isGone = (error: unknown) => typeof error === "object" && error !== null && (error as { status?: number }).status === 410;

export class LiveFeed {
  items: Notification[] = [];
  applied = 0;
  state: LiveState = "connecting";
  /** Counters that tests and the page can show: what the rules did. */
  stats = { repeatsDropped: 0, gapsRead: 0, resets: 0, reconnects: 0 };

  private readonly api: LiveApi;
  private readonly options: LiveOptions;
  private readonly timers: Timers;
  private listeners = new Set<() => void>();
  private socket: LiveSocket | null = null;
  private buffer: Notification[] = [];
  private live = false;
  private attempt = 0;
  private generation = 0;
  private cancelWatchdog: (() => void) | null = null;
  private cancelRetry: (() => void) | null = null;
  private heartbeatMs = 15_000;
  private stopped = false;

  constructor(api: LiveApi, options: LiveOptions) {
    this.api = api;
    this.options = options;
    this.timers = options.timers ?? realTimers;
  }

  onChange(listener: () => void): () => void {
    this.listeners.add(listener);
    return () => this.listeners.delete(listener);
  }

  private changed(state?: LiveState) {
    if (state) this.state = state;
    this.listeners.forEach((listener) => listener());
  }

  async start(): Promise<void> {
    this.stopped = false;
    await this.connect();
  }

  stop(): void {
    this.stopped = true;
    this.cancelRetry?.();
    this.cancelWatchdog?.();
    const socket = this.socket;
    this.socket = null;
    socket?.close(1000);
    this.changed("ended");
  }

  // --- connection

  private async connect(): Promise<void> {
    const mine = ++this.generation;
    this.live = false;
    this.buffer = [];
    this.changed("connecting");
    try {
      const ticket = await this.api.ticket();
      if (mine !== this.generation || this.stopped) return;
      const socket = this.options.open(ticket);
      this.socket = socket;
      socket.onmessage = (data) => this.onFrame(mine, data);
      socket.onclose = (code) => this.onClose(mine, code);
      socket.onopen = () => void this.sync(mine);
    } catch (error) {
      if ((error as { status?: number }).status === 401) {
        // no session: there is nothing to reconnect to
        this.stopped = true;
        this.changed("ended");
        return;
      }
      this.retry(mine);
    }
  }

  private onClose(mine: number, code: number): void {
    if (mine !== this.generation) return;
    this.cancelWatchdog?.();
    this.socket = null;
    this.live = false;
    if (this.stopped) return;
    if (code === CLOSE_POLICY) {
      this.stopped = true;
      this.changed("ended");
      return;
    }
    this.retry(mine);
  }

  private retry(mine: number): void {
    if (mine !== this.generation || this.stopped) return;
    const pause = (this.options.backoff ?? defaultBackoff)(this.attempt++);
    this.stats.reconnects++;
    this.changed("waiting");
    this.cancelRetry = this.timers.after(pause, () => void this.connect());
  }

  private watch(mine: number): void {
    this.cancelWatchdog?.();
    const silence = this.heartbeatMs * (this.options.silentHeartbeats ?? 2.5);
    this.cancelWatchdog = this.timers.after(silence, () => {
      if (mine !== this.generation) return;
      // nothing arrived for too long: the connection is dead even if nobody told us
      const socket = this.socket;
      this.onClose(mine, 4000);
      socket?.close(4000);
    });
  }

  // --- the rules

  private onFrame(mine: number, data: string): void {
    if (mine !== this.generation) return;
    let frame: { type?: string; heartbeat_s?: number } & Partial<Notification>;
    try {
      frame = JSON.parse(data);
    } catch {
      return;
    }
    if (frame.type === "hello" && typeof frame.heartbeat_s === "number" && frame.heartbeat_s > 0) {
      this.heartbeatMs = frame.heartbeat_s * 1000;
    }
    this.watch(mine);
    if (frame.type !== "notification" || typeof frame.pos !== "number") return;
    const note = frame as Notification;
    if (!this.live) {
      this.buffer.push(note);
      return;
    }
    void this.applyLive(mine, note);
  }

  private async sync(mine: number): Promise<void> {
    try {
      const head = await this.api.head();
      await this.readHistory(head);
      if (mine !== this.generation) return;
      // no await between the empty buffer and `live = true`: nothing can slip in between
      while (this.buffer.length > 0) {
        const note = this.buffer.shift() as Notification;
        await this.applyLive(mine, note);
      }
      if (mine !== this.generation) return;
      this.live = true;
      this.attempt = 0;
      this.changed("live");
    } catch {
      this.socket?.close(4001);
      this.onClose(mine, 4001);
    }
  }

  private apply(note: Notification): void {
    if (note.pos <= this.applied) {
      this.stats.repeatsDropped++;
      return;
    }
    this.applied = note.pos;
    this.items = [...this.items, note];
    this.changed();
  }

  private async readHistory(head: number): Promise<void> {
    if (this.applied === 0 && this.items.length === 0 && head > 0) return this.initial();
    while (this.applied < head) {
      let page: Page;
      try {
        page = await this.api.page(this.applied, 50);
      } catch (error) {
        if (!isGone(error)) throw error;
        await this.reset();
        return;
      }
      page.items.forEach((note) => this.apply(note));
      if (page.items.length === 0 || !page.has_more) return;
    }
  }

  /** A client with no state shows the newest page and continues from its head. */
  private async initial(): Promise<void> {
    const page = await this.api.page(null, 50);
    page.items.forEach((note) => this.apply(note));
    this.applied = Math.max(this.applied, page.head);
  }

  /** The cursor is older than the history that is kept: take the current state. */
  private async reset(): Promise<void> {
    this.stats.resets++;
    this.items = [];
    this.applied = 0;
    await this.initial();
    this.changed();
  }

  private async applyLive(mine: number, note: Notification): Promise<void> {
    if (note.pos <= this.applied) {
      this.stats.repeatsDropped++;
    } else if (note.pos === this.applied + 1) {
      this.apply(note);
    } else {
      this.stats.gapsRead++;
      await this.readHistory(note.pos);
      if (mine === this.generation && note.pos > this.applied) this.apply(note);
    }
  }
}
