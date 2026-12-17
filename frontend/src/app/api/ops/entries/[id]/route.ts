import { forward } from "@/lib/dpc-proxy";

export async function GET(_: Request, { params }: { params: Promise<{ id: string }> }) {
  return forward(`/v1/entries/${encodeURIComponent((await params).id)}`);
}
