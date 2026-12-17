/** Server side only: forwards a call of the browser to the DPC API and adds the Bearer token. */

const PASSED_BACK = ["content-type", "location", "retry-after", "x-request-id"];

export async function forward(path: string, init: { method?: string; body?: string; idempotencyKey?: string | null } = {}): Promise<Response> {
  let upstream: Response;
  try {
    upstream = await fetch((process.env.DPC_API_URL ?? "http://localhost:8000") + path, {
      method: init.method ?? "GET",
      body: init.body,
      cache: "no-store",
      signal: AbortSignal.timeout(10_000),
      headers: {
        Authorization: `Bearer ${process.env.DPC_API_TOKEN ?? "dev-token"}`,
        ...(init.body === undefined ? {} : { "Content-Type": "application/json" }),
        ...(init.idempotencyKey ? { "Idempotency-Key": init.idempotencyKey } : {}),
      },
    });
  } catch {
    return Response.json(
      { type: "about:blank/network", title: "The turnstile service is unreachable", status: 502 },
      { status: 502, headers: { "content-type": "application/problem+json" } },
    );
  }
  const headers = new Headers();
  for (const name of PASSED_BACK) {
    const value = upstream.headers.get(name);
    if (value !== null) headers.set(name, value);
  }
  return new Response(await upstream.arrayBuffer(), { status: upstream.status, headers });
}
