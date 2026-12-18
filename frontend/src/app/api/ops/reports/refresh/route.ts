import { forward } from "@/lib/dpc-proxy";
import { refuseUnlessStaff } from "@/lib/ops-guard";

/** Starts the Spark report. The browser does not choose the data set or the execution plan: only the button exists. */
export async function POST(request: Request) {
  const refused = await refuseUnlessStaff(request);
  if (refused) return refused;
  return forward("/v1/reports/main/refresh", { method: "POST", body: JSON.stringify({ dataset: "small" }) });
}
