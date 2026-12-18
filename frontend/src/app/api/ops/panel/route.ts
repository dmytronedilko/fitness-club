import { forward } from "@/lib/dpc-proxy";
import { refuseUnlessStaff } from "@/lib/ops-guard";

/** Finalized 15-minute windows of the load panel, written by the stream job. */
export async function GET(request: Request) {
  const refused = await refuseUnlessStaff(request);
  if (refused) return refused;
  return forward("/v1/panel");
}
