/** Turnstile and occupancy, through the route handlers /api/ops/* of this application. */
import type { components } from "./api/dpc";
import { ApiError, toError } from "./client.ts";

type Schemas = components["schemas"];
export type Entry = Schemas["Entry"];
export type ClubLoad = Schemas["ClubLoad"];
export type Direction = Schemas["Direction"];
export type ComputeJob = Schemas["ComputeJob"];
export type Histogram = Schemas["Histogram"];
export type NoShowForecast = Schemas["NoShowForecast"];

const FINAL = new Set<Entry["state"]>(["done", "rejected", "failed"]);

export const DEMO_CLUBS = [
  { id: "club-center", name: "FitClub Центр" },
  { id: "club-saltivka", name: "FitClub Салтівка" },
];

/** Passes of the seed data, chosen on the kiosk instead of a card reader. */
export const DEMO_MEMBERS = [
  { id: "u-visitor1", name: "Олена Коваль" },
  { id: "u-visitor2", name: "Андрій Мельник" },
];

const REASONS: Record<string, string> = {
  "unknown-member": "абонемент не знайдено",
  "no-visits-left": "на абонементі не лишилося відвідувань",
  "club-full": "зал заповнений",
  "club-empty": "у залі нікого немає",
  "processing-error": "помилка оброблення, зверніться до адміністратора",
  "service-restarted": "сервіс перезапускався, прикладіть абонемент ще раз",
};

/** One sentence for the screen of the turnstile. */
export function describe(entry: Entry): string {
  switch (entry.state) {
    case "queued":
      return "Запит у черзі…";
    case "processing":
      return "Перевіряємо абонемент…";
    case "done":
      return entry.direction === "in" ? "Проходьте. Гарного тренування!" : "Вихід записано. До зустрічі!";
    default:
      return `Прохід не виконано: ${REASONS[entry.reason ?? ""] ?? entry.reason}.`;
  }
}

export function createOps(
  fetcher: typeof fetch = (...args) => fetch(...args),
  wait: (ms: number) => Promise<void> = (ms) => new Promise((resolve) => setTimeout(resolve, ms)),
) {
  async function request<T>(path: string, init: RequestInit = {}): Promise<T> {
    let response: Response;
    try {
      response = await fetcher(`/api/ops${path}`, { cache: "no-store", ...init });
    } catch {
      throw new ApiError(0, "network", "Server is unreachable", null, null);
    }
    if (!response.ok) throw await toError(response);
    return (await response.json()) as T;
  }

  const post = <T>(path: string, body: unknown) =>
    request<T>(path, { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(body) });

  return {
    /** Visits of the interval [a; b] of the day, hours from 7:00: the integral of the intensity of visitors. */
    forecast: (a: number, b: number) => post<ComputeJob>("/forecast", { a, b }),
    /** Stays in the club by 15-minute bins: the real ones from the ledger, or the model. */
    stays: (source: "ledger" | "generated") => request<Histogram>(`/histogram?source=${source}`),
    /** No-shows of the classes of the next `days` days, by Monte Carlo. */
    noShows: (days: number) => post<NoShowForecast>("/no-shows", { horizon_days: days }),
    clubLoad: (clubId: string) => request<ClubLoad>(`/club-load/${encodeURIComponent(clubId)}`),
    /**
     * Sends one pass and follows it to its final state. `onState` sees every answer on the way.
     * Nothing is retried: a 429 reaches the caller together with its Retry-After.
     */
    pass: async (
      body: { member_id: string; club_id: string; direction: Direction },
      onState: (entry: Entry) => void,
      { pollMs = 250, attempts = 120 } = {},
    ): Promise<Entry> => {
      // One key for the whole pass: a repeated send of the same body (a lost answer) is accepted once
      const entryId = crypto.randomUUID();
      const accepted = await request<Schemas["EntryAccepted"]>("/entries", {
        method: "POST",
        headers: { "Content-Type": "application/json", "Idempotency-Key": `pass-${entryId}` },
        body: JSON.stringify({ ...body, entry_id: entryId, event_time: new Date().toISOString() }),
      });
      for (let i = 0; i < attempts; i++) {
        const entry = await request<Entry>(`/entries/${encodeURIComponent(accepted.id)}`);
        onState(entry);
        if (FINAL.has(entry.state)) return entry;
        await wait(pollMs);
      }
      throw new ApiError(0, "network", "No final state in time", null, null);
    },
  };
}

export const ops = createOps();
