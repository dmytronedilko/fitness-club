import { forward } from "@/lib/dpc-proxy";
import { refuseUnlessStaff } from "@/lib/ops-guard";

export async function GET(request: Request, { params }: { params: Promise<{ id: string }> }) {
  return (await refuseUnlessStaff(request)) ?? forward(`/v1/club-load/${encodeURIComponent((await params).id)}`);
}
