/** Client of the Web API. Talks to the system only through nginx (NEXT_PUBLIC_WEB_API_URL). */
import type { components } from "./api/web";

type Schemas = components["schemas"];
export type GymClass = Schemas["GymClass"];
export type Enrollment = Schemas["Enrollment"];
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

export function createClient(baseUrl: string, fetcher: typeof fetch = (...args) => fetch(...args)) {
  async function request<T>(path: string, init: RequestInit = {}): Promise<T> {
    let response: Response;
    try {
      response = await fetcher(baseUrl + path, { cache: "no-store", ...init });
    } catch {
      throw new ApiError(0, "network", "Server is unreachable", null, null);
    }
    if (!response.ok) throw await toError(response);
    // Only the fields the client uses are read, so unknown extra fields do no harm.
    return (await response.json()) as T;
  }

  const as = (userId: string) => ({ "X-User-Id": userId });
  const enrollment = (id: string, action: string) => `/v1/enrollments/${encodeURIComponent(id)}/${action}`;

  return {
    classes: async () => (await request<Schemas["ClassList"]>("/v1/classes")).items,
    gymClass: (id: string) => request<GymClass>(`/v1/classes/${encodeURIComponent(id)}`),
    /** One attempt of the main operation. Callers repeat it with the same key, see retry.ts. */
    enrollOnce: (userId: string, body: EnrollmentCreate, key: string) =>
      request<Enrollment>("/v1/enrollments", {
        method: "POST",
        headers: { ...as(userId), "Content-Type": "application/json", "Idempotency-Key": key },
        body: JSON.stringify(body),
        signal: AbortSignal.timeout(8_000),
      }),
    /** Safe to repeat: cancelling a cancelled enrollment returns its state. */
    cancel: (userId: string, id: string) =>
      request<Enrollment>(enrollment(id, "cancel"), { method: "POST", headers: as(userId) }),
    /** Accepts the offer the user is looking at: a change made meanwhile gives 412. */
    accept: (userId: string, e: Pick<Enrollment, "id" | "version">) =>
      request<Enrollment>(enrollment(e.id, "accept"), {
        method: "POST",
        headers: { ...as(userId), "If-Match": `"${e.version}"` },
      }),
    /** Every page of the list, following next_cursor until it is null. */
    allEnrollments: async (userId: string, limit = 10) => {
      const items: Enrollment[] = [];
      let cursor: string | null = null;
      do {
        const query = new URLSearchParams({ limit: String(limit), ...(cursor ? { cursor } : {}) });
        const page: Schemas["EnrollmentPage"] = await request(`/v1/enrollments?${query}`, { headers: as(userId) });
        items.push(...page.items);
        cursor = page.next_cursor;
      } while (cursor);
      return items;
    },
  };
}

export const api = createClient(process.env.NEXT_PUBLIC_WEB_API_URL ?? "http://localhost:8080");
