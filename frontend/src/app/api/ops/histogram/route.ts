import { forward } from "@/lib/dpc-proxy";
import { refuseUnlessStaff } from "@/lib/ops-guard";

/** The histogram of stays in the club; the real visits of the ledger when asked, a model otherwise. */
export async function GET(request: Request) {
  const refused = await refuseUnlessStaff(request);
  if (refused) return refused;
  const source = new URL(request.url).searchParams.get("source") === "ledger" ? "ledger" : "generated";
  return forward(`/v1/histogram?workers=4&source=${source}&n=200000&bin=15`);
}
