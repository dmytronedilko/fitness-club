/** Server side only: who may use the /api/ops/* handlers, which add the Bearer token of the DPC API. */

const problem = (status: number, slug: string, title: string) =>
  Response.json(
    { type: `about:blank/${slug}`, title, status },
    { status, headers: { "content-type": "application/problem+json" } },
  );

/** Null if the request may go on, otherwise the answer to give instead. */
export async function refuseUnlessStaff(
  request: Request,
  fetcher: typeof fetch = fetch,
  clientOrigin: string = process.env.CLIENT_ORIGIN ?? "http://localhost:8081",
  webApiUrl: string = process.env.WEB_API_URL ?? "http://localhost:8080",
): Promise<Response | null> {
  if (request.method !== "GET" && request.method !== "HEAD") {
    const origin = request.headers.get("origin");
    const site = request.headers.get("sec-fetch-site");
    const foreign = origin !== null ? origin !== clientOrigin : site === "same-site" || site === "cross-site";
    if (foreign || site === "cross-site") return problem(403, "cross-origin-request", "Request from another site");
  }
  const cookie = request.headers.get("cookie");
  if (!cookie) return problem(401, "unauthenticated", "Authentication required");
  let answer: Response;
  try {
    // the Web API decides who this is; the handler only asks
    answer = await fetcher(`${webApiUrl}/v1/me`, {
      headers: { Cookie: cookie },
      cache: "no-store",
      signal: AbortSignal.timeout(5_000),
    });
  } catch {
    return problem(502, "network", "The Web API is unreachable");
  }
  if (answer.status === 401) return problem(401, "unauthenticated", "Authentication required");
  if (!answer.ok) return problem(502, "network", "The Web API did not confirm the session");
  const me = (await answer.json()) as { role?: string };
  return me.role === "staff" ? null : problem(403, "staff-only", "This action is for staff");
}
