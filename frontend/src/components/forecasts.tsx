"use client";

import { useState } from "react";
import { ProblemView } from "@/components/problem";
import { ApiError } from "@/lib/client";
import { formatMoment } from "@/lib/format";
import { ops, type ComputeJob, type Histogram, type NoShowForecast } from "@/lib/ops";

const CLUB_ZONE = "Europe/Kyiv";
const number = (value: number, digits = 0) =>
  value.toLocaleString("uk-UA", { minimumFractionDigits: digits, maximumFractionDigits: digits });
const hour = (t: number) => `${String(7 + Math.floor(t)).padStart(2, "0")}:${String(Math.round((t % 1) * 60)).padStart(2, "0")}`;
const asError = (thrown: unknown) => (thrown instanceof ApiError ? thrown : new ApiError(0, "unknown", String(thrown), null, null));

/** One button, one answer: the three forecasts share how they ask and how they fail. */
function useRequest<T>(load: () => Promise<T>) {
  const [data, setData] = useState<T | null>(null);
  const [error, setError] = useState<ApiError | null>(null);
  const [busy, setBusy] = useState(false);
  async function run() {
    setBusy(true);
    try {
      setData(await load());
      setError(null);
    } catch (thrown) {
      setError(asError(thrown));
    } finally {
      setBusy(false);
    }
  }
  return { data, error, busy, run };
}

export function VisitsForecast() {
  const [from, setFrom] = useState(0);
  const [to, setTo] = useState(16);
  const { data, error, busy, run } = useRequest<ComputeJob>(() => ops.forecast(from, to));
  const result = data?.result;
  return (
    <section>
      <h2>Прогноз відвідувань</h2>
      <p className="muted small">
        Інтеграл інтенсивності відвідувачів λ(t) = 30 + 90·sin²(πt/16) за вибраний проміжок доби. За ним планують роботу тренерів і
        прибирання.
      </p>
      <form
        className="inline"
        onSubmit={(event) => {
          event.preventDefault();
          void run();
        }}
      >
        <label>
          З{" "}
          <input type="number" min={0} max={15} step={1} value={from} onChange={(e) => setFrom(Number(e.target.value))} /> ({hour(from)})
        </label>
        <label>
          до{" "}
          <input type="number" min={1} max={16} step={1} value={to} onChange={(e) => setTo(Number(e.target.value))} /> ({hour(to)})
        </label>
        <button type="submit" disabled={busy || !(from < to)}>
          {busy ? "Рахуємо…" : "Порахувати"}
        </button>
      </form>
      {error && <ProblemView error={error} />}
      {result && (
        <p>
          <strong>Очікується {number(result.value, 0)} відвідувань</strong> з {hour(from)} до {hour(to)}.{" "}
          <span className="muted small">
            Еталон {number(result.reference, 0)}; похибка {result.error.toExponential(1)} при допустимих {result.tolerance.toExponential(1)};{" "}
            {result.workers} процеси, {number(result.wall_s, 2)} с.
          </span>
        </p>
      )}
    </section>
  );
}

export function StaysHistogram() {
  const [source, setSource] = useState<"ledger" | "generated">("generated");
  const { data, error, busy, run } = useRequest<Histogram>(() => ops.stays(source));
  const peak = data ? Math.max(...data.histogram.map((row) => row.count), 1) : 1;
  return (
    <section>
      <h2>Тривалість перебування</h2>
      <p className="muted small">Гістограма за інтервалами по 15 хвилин. Кожен процес будує свою частину, наприкінці їх об&apos;єднують.</p>
      <form
        className="inline"
        onSubmit={(event) => {
          event.preventDefault();
          void run();
        }}
      >
        <label>
          Дані{" "}
          <select value={source} onChange={(e) => setSource(e.target.value as "ledger" | "generated")}>
            <option value="generated">модель, 200 000 візитів</option>
            <option value="ledger">журнал турнікета</option>
          </select>
        </label>
        <button type="submit" disabled={busy}>
          {busy ? "Будуємо…" : "Побудувати"}
        </button>
      </form>
      {error && <ProblemView error={error} />}
      {data && data.histogram.length === 0 && <p className="muted">У журналі ще немає завершених відвідувань (вхід і вихід).</p>}
      {data && data.histogram.length > 0 && (
        <>
          <ul className="histogram">
            {data.histogram.map((row) => (
              <li key={row.from}>
                <span className="label">
                  {row.from}–{row.to} хв
                </span>
                <span className="bar" role="img" aria-label={`${row.count} візитів`}>
                  <span style={{ width: `${(100 * row.count) / peak}%` }} />
                </span>
                <span className="count">{number(row.count)}</span>
              </li>
            ))}
          </ul>
          <p className="muted small">
            Усього {number(data.total)} візитів, у середньому {number(data.minutes_sum / data.total, 1)} хв; {data.workers} процеси,{" "}
            {number(data.wall_s, 2)} с.
          </p>
        </>
      )}
    </section>
  );
}

export function NoShows() {
  const [days, setDays] = useState(60);
  const { data, error, busy, run } = useRequest<NoShowForecast>(() => ops.noShows(days));
  return (
    <section>
      <h2>Прогноз неявок</h2>
      <p className="muted small">
        Розклад береться з Web-частини. Припущення: тренування заповнене повністю, кожен записаний не приходить із ймовірністю 12 %. Оцінка —
        метод Монте-Карло; поруч точне значення.
      </p>
      <form
        className="inline"
        onSubmit={(event) => {
          event.preventDefault();
          void run();
        }}
      >
        <label>
          Горизонт{" "}
          <select value={days} onChange={(e) => setDays(Number(e.target.value))}>
            <option value={7}>7 днів</option>
            <option value={30}>30 днів</option>
            <option value={60}>60 днів</option>
          </select>
        </label>
        <button type="submit" disabled={busy}>
          {busy ? "Рахуємо…" : "Порахувати"}
        </button>
      </form>
      {error && <ProblemView error={error} />}
      {data && (
        <>
          <table>
            <thead>
              <tr>
                <th>Тренування</th>
                <th>Початок</th>
                <th>Записано</th>
                <th>Неявок, оцінка</th>
                <th>Неявок, точно</th>
                <th>Звільниться місце</th>
              </tr>
            </thead>
            <tbody>
              {data.classes?.map((row) => (
                <tr key={row.class_id}>
                  <td>{row.title}</td>
                  <td>{row.starts_at ? formatMoment(row.starts_at, CLUB_ZONE) : ""}</td>
                  <td>{row.bookings}</td>
                  <td>
                    {number(row.no_shows?.mean ?? 0, 2)} ± {number(row.no_shows?.stderr ?? 0, 2)}
                  </td>
                  <td>{number(row.no_shows?.exact_mean ?? 0, 2)}</td>
                  <td>{number(100 * (row.free_place?.estimate ?? 0), 1)} %</td>
                </tr>
              ))}
            </tbody>
          </table>
          <p className="muted small">
            За весь період очікується {number(data.total?.mean ?? 0, 1)} неявок (точно {number(data.total?.exact_mean ?? 0, 1)}); вибірок{" "}
            {number(data.samples ?? 0)}, {data.workers} процеси, {number(data.wall_s ?? 0, 2)} с.
          </p>
        </>
      )}
    </section>
  );
}
