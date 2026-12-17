import { forward } from "@/lib/dpc-proxy";
import { refuseUnlessStaff } from "@/lib/ops-guard";

/** The forecast of no-shows for the classes of the next days. */
export async function POST(request: Request) {
  const refused = await refuseUnlessStaff(request);
  if (refused) return refused;
  const { horizon_days } = (await request.json().catch(() => ({}))) as { horizon_days?: unknown };
  const days = typeof horizon_days === "number" && horizon_days >= 1 && horizon_days <= 60 ? Math.floor(horizon_days) : 7;
  return forward("/v1/forecasts/no-shows", {
    method: "POST",
    body: JSON.stringify({ samples: 20_000, no_show_probability: 0.12, workers: 4, horizon_days: days }),
  });
}
