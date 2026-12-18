import { forward } from "@/lib/dpc-proxy";
import { refuseUnlessStaff } from "@/lib/ops-guard";

/** The state of the last report job and the published report (visits by trainers and hours). */
export async function GET(request: Request) {
  const refused = await refuseUnlessStaff(request);
  if (refused) return refused;
  return forward("/v1/reports/main");
}
