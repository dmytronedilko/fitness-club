import { forward } from "@/lib/dpc-proxy";
import { refuseUnlessStaff } from "@/lib/ops-guard";

export async function POST(request: Request) {
  return (await refuseUnlessStaff(request)) ?? forward("/v1/entries", {
      method: "POST",
      body: await request.text(),
      idempotencyKey: request.headers.get("idempotency-key"),
    });
}
