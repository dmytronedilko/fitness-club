import { forward } from "@/lib/dpc-proxy";

export async function POST(request: Request) {
  return forward("/v1/entries", { method: "POST", body: await request.text() });
}
