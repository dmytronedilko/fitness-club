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
export type Report = Schemas["Report"];
export type ReportRow = Schemas["ReportRow"];
export type Panel = Schemas["Panel"];
export type PanelWindow = Schemas["PanelWindow"];

export interface TrainerTotal {
  trainer_id: string;
  trainer_name: string;
  visits: number;
  hours: number;
}

/** Visits and hours per trainer: the average is never taken from averages, only sums are added. */
export function trainerTotals(rows: ReportRow[]): TrainerTotal[] {
  const byTrainer = new Map<string, { name: string; visits: number; minutes: number }>();
  for (const row of rows) {
    const total = byTrainer.get(row.trainer_id) ?? { name: row.trainer_name, visits: 0, minutes: 0 };
    total.visits += row.visits;
    total.minutes += row.total_minutes;
    byTrainer.set(row.trainer_id, total);
  }
  return [...byTrainer.entries()]
    .map(([trainer_id, t]) => ({ trainer_id, trainer_name: t.name, visits: t.visits, hours: t.minutes / 60 }))
    .sort((a, b) => b.visits - a.visits || a.trainer_id.localeCompare(b.trainer_id));
}

const JOB_FINAL = new Set(["done", "failed"]);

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
    /** The panel of finalized 15-minute windows (the stream job), the newest windows last. */
    panel: () => request<Panel>("/panel"),
    report: () => request<Report>("/reports"),
    /**
     * Starts the report and follows the job until it is done or failed. The previous report stays readable the whole
     * time: it is replaced atomically by the new one.
     */
    refreshReport: async (onState: (report: Report) => void, { pollMs = 1000, attempts = 300 } = {}): Promise<Report> => {
      const started = await request<{ job: Report["job"] }>("/reports/refresh", { method: "POST" });
      for (let i = 0; i < attempts; i++) {
        await wait(pollMs);
        const report = await request<Report>("/reports");
        onState(report);
        if (report.job.run === started.job.run && JOB_FINAL.has(report.job.state)) return report;
      }
      throw new ApiError(0, "network", "The report did not finish in time", null, null);
    },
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
