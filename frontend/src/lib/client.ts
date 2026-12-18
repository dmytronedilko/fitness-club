/** Client of the Web API. Talks to the system only through nginx (NEXT_PUBLIC_WEB_API_URL). */
import type { components } from "./api/web";

type Schemas = components["schemas"];
export type GymClass = Schemas["GymClass"];
export type Enrollment = Schemas["Enrollment"];
export type Me = Schemas["Me"];
export type Operation = Schemas["Operation"];
/** An operation with what the answer said about waiting: Retry-After in seconds, if it was sent. */
export type Observed = { operation: Operation; retryAfter: number | null };
export type EnrollmentCreate = { class_id: string; on_full?: "reject" | "waitlist"; payment?: "membership" | "single" };

/** A failed request. `slug` is the last segment of the Problem Details `type`. */
export class ApiError extends Error {
  // fields are declared by hand: Node runs the tests by stripping types, without parameter properties
  readonly status: number;
  readonly slug: string;
  readonly title: string;
  readonly detail: string | null;
  readonly requestId: string | null;
  /** Seconds from the Retry-After header of a 429 or 503, if the server sent one. */
  readonly retryAfter: number | null;

  constructor(
    status: number,
    slug: string,
    title: string,
    detail: string | null,
    requestId: string | null,
    retryAfter: number | null = null,
  ) {
    super(title);
    this.status = status;
    this.slug = slug;
    this.title = title;
    this.detail = detail;
    this.requestId = requestId;
    this.retryAfter = retryAfter;
  }
}

export async function toError(response: Response): Promise<ApiError> {
  const requestId = response.headers.get("x-request-id");
  const seconds = Number.parseInt(response.headers.get("retry-after") ?? "", 10);
  const retryAfter = Number.isNaN(seconds) ? null : seconds;
  if (response.headers.get("content-type")?.startsWith("application/problem+json")) {
    const problem = (await response.json()) as Partial<Schemas["Problem"]>;
    const slug = problem.type?.split("/").at(-1) ?? "unknown";
    const title = problem.title ?? response.statusText;
    return new ApiError(response.status, slug, title, problem.detail ?? null, requestId, retryAfter);
  }
  // for example a 502 page made by nginx while no instance answers
  const title = response.statusText || "Unexpected answer";
  return new ApiError(response.status, "not-a-problem", title, null, requestId, retryAfter);
}

export const API_URL = process.env.NEXT_PUBLIC_WEB_API_URL ?? "http://localhost:8080";

export function createClient(baseUrl: string, fetcher: typeof fetch = (...args) => fetch(...args)) {
  async function request<T>(path: string, init: RequestInit = {}): Promise<T> {
    return (await requestWithHeaders<T>(path, init)).body;
  }

  async function requestWithHeaders<T>(path: string, init: RequestInit = {}): Promise<{ body: T; headers: Headers }> {
    let response: Response;
    try {
      // the session is an HttpOnly cookie: the browser attaches it, this code never sees it
      response = await fetcher(baseUrl + path, { cache: "no-store", credentials: "include", ...init });
    } catch {
      throw new ApiError(0, "network", "Server is unreachable", null, null);
    }
    if (!response.ok) throw await toError(response);
    if (response.status === 204) return { body: undefined as T, headers: response.headers };
    // Only the fields the client uses are read, so unknown extra fields do no harm.
    return { body: (await response.json()) as T, headers: response.headers };
  }

  const retryAfterOf = (headers: Headers): number | null => {
    const seconds = Number.parseInt(headers.get("retry-after") ?? "", 10);
    return Number.isNaN(seconds) ? null : seconds;
  };

  const enrollment = (id: string, action: string) => `/v1/enrollments/${encodeURIComponent(id)}/${action}`;

  return {
    me: () => request<Me>("/v1/me"),
    login: (login: string, password: string) =>
      request<Schemas["SessionInfo"]>("/v1/auth/login", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ login, password }),
      }),
    logout: () => request<void>("/v1/auth/logout", { method: "POST" }),
    /** Staff only; the server decides, whatever the page shows. */
    closeClass: (id: string) =>
      request<GymClass>(`/v1/classes/${encodeURIComponent(id)}/close`, { method: "POST" }),
    getEnrollment: (id: string) => request<Enrollment>(`/v1/enrollments/${encodeURIComponent(id)}`),
    classes: async () => (await request<Schemas["ClassList"]>("/v1/classes")).items,
    gymClass: (id: string) => request<GymClass>(`/v1/classes/${encodeURIComponent(id)}`),
    /** One attempt of the main operation. Callers repeat it with the same key, see retry.ts. */
    enrollOnce: (body: EnrollmentCreate, key: string) =>
      request<Enrollment>("/v1/enrollments", {
        method: "POST",
        headers: { "Content-Type": "application/json", "Idempotency-Key": key },
        body: JSON.stringify(body),
        signal: AbortSignal.timeout(8_000),
      }),
    /** Safe to repeat: cancelling a cancelled enrollment returns its state. */
    cancel: (id: string) => request<Enrollment>(enrollment(id, "cancel"), { method: "POST" }),
    /** Accepts the offer the user is looking at: a change made meanwhile gives 412. */
    accept: (e: Pick<Enrollment, "id" | "version">) =>
      request<Enrollment>(enrollment(e.id, "accept"), { method: "POST", headers: { "If-Match": `"${e.version}"` } }),
    /** Starts the charge of a class from the membership: 202, the state is read with `operation`. */
    startVisit: async (enrollmentId: string, key: string): Promise<Observed> => {
      const { body, headers } = await requestWithHeaders<Operation>(enrollment(enrollmentId, "visits"), {
        method: "POST",
        headers: { "Idempotency-Key": key },
        signal: AbortSignal.timeout(8_000),
      });
      return { operation: body, retryAfter: retryAfterOf(headers) };
    },
    /** The state of a long operation; Retry-After says when to ask again. */
    operation: async (id: string): Promise<Observed> => {
      const { body, headers } = await requestWithHeaders<Operation>(`/v1/operations/${encodeURIComponent(id)}`);
      return { operation: body, retryAfter: retryAfterOf(headers) };
    },
    /** A one-time ticket for the WebSocket: the connection cannot send a cookie of another origin, the URL carries this. */
    wsTicket: async () => (await request<Schemas["WsTicket"]>("/v1/ws-tickets", { method: "POST" })).ticket,
    notificationHead: async () => (await request<Schemas["NotificationHead"]>("/v1/me/notifications/head")).head,
    /** The feed: without `after` the newest page, with it what came after that position; a stale one is a 410. */
    notifications: (after: number | null, limit = 50) =>
      request<Schemas["NotificationPage"]>(
        `/v1/me/notifications?${new URLSearchParams({ limit: String(limit), ...(after === null ? {} : { after: String(after) }) })}`,
      ),
    /** Every page of the list, following next_cursor until it is null. */
    allEnrollments: async (limit = 10) => {
      const items: Enrollment[] = [];
      let cursor: string | null = null;
      do {
        const query = new URLSearchParams({ limit: String(limit), ...(cursor ? { cursor } : {}) });
        const page: Schemas["EnrollmentPage"] = await request(`/v1/enrollments?${query}`);
        items.push(...page.items);
        cursor = page.next_cursor;
      } while (cursor);
      return items;
    },
  };
}

export const api = createClient(API_URL);

/** How the live channel reaches the page: tickets and the feed through the same client, the socket through nginx. */
export function liveApi(c: ReturnType<typeof createClient> = api) {
  return {
    ticket: c.wsTicket,
    head: c.notificationHead,
    page: c.notifications,
  };
}

export const liveUrl = (ticket: string) => `${API_URL.replace(/^http/, "ws")}/v1/ws?ticket=${encodeURIComponent(ticket)}`;
