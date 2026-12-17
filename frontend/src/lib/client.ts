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

  constructor(status: number, slug: string, title: string, detail: string | null, requestId: string | null) {
    super(title);
    this.status = status;
    this.slug = slug;
    this.title = title;
    this.detail = detail;
    this.requestId = requestId;
  }
}

async function toError(response: Response): Promise<ApiError> {
  const requestId = response.headers.get("x-request-id");
  if (response.headers.get("content-type")?.startsWith("application/problem+json")) {
    const problem = (await response.json()) as Partial<Schemas["Problem"]>;
    const slug = problem.type?.split("/").at(-1) ?? "unknown";
    return new ApiError(response.status, slug, problem.title ?? response.statusText, problem.detail ?? null, requestId);
  }
  // for example a 502 page made by nginx while no instance answers
  return new ApiError(response.status, "not-a-problem", response.statusText || "Unexpected answer", null, requestId);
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

  return {
    classes: async () => (await request<Schemas["ClassList"]>("/v1/classes")).items,
    gymClass: (id: string) => request<GymClass>(`/v1/classes/${encodeURIComponent(id)}`),
    enroll: (userId: string, body: EnrollmentCreate) =>
      request<Enrollment>("/v1/enrollments", {
        method: "POST",
        headers: { ...as(userId), "Content-Type": "application/json" },
        body: JSON.stringify(body),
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
