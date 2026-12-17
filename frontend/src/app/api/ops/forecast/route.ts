import { forward } from "@/lib/dpc-proxy";
import { refuseUnlessStaff } from "@/lib/ops-guard";

/** The forecast of visits for an interval of the day. The size of the computation is set here, not by the browser. */
export async function POST(request: Request) {
  const refused = await refuseUnlessStaff(request);
  if (refused) return refused;
  const { a, b } = (await request.json().catch(() => ({}))) as { a?: unknown; b?: unknown };
  if (typeof a !== "number" || typeof b !== "number") {
    return Response.json(
      { type: "about:blank/invalid-request", title: "a and b must be numbers", status: 422 },
      { status: 422, headers: { "content-type": "application/problem+json" } },
    );
  }
  return forward("/v1/compute", {
    method: "POST",
    body: JSON.stringify({ a, b, n: 2_000_000, workers: 4, method: "midpoint", order: "pairwise" }),
  });
}
