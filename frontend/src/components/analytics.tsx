"use client";

import { useEffect, useState } from "react";
import { ProblemView } from "@/components/problem";
import { ApiError } from "@/lib/client";
import { ops, trainerTotals, type Panel, type Report } from "@/lib/ops";

const number = (value: number, digits = 0) =>
  value.toLocaleString("uk-UA", { minimumFractionDigits: digits, maximumFractionDigits: digits });
const asError = (thrown: unknown) => (thrown instanceof ApiError ? thrown : new ApiError(0, "unknown", String(thrown), null, null));
const time = (iso: string) => new Date(iso).toLocaleTimeString("uk-UA", { hour: "2-digit", minute: "2-digit", timeZone: "Europe/Kyiv" });
const day = (iso: string) => new Date(iso).toLocaleDateString("uk-UA", { timeZone: "Europe/Kyiv" });

/** The Spark report: one button starts the job; the published report stays on screen until the new one replaces it. */
export function VisitsReport() {
  const [report, setReport] = useState<Report | null>(null);
  const [error, setError] = useState<ApiError | null>(null);
  const [busy, setBusy] = useState(false);

  useEffect(() => {
    ops
      .report()
      .then(setReport)
      .catch((thrown: unknown) => {
        // 404: nothing has been computed yet - that is not an error for the screen
        if (!(thrown instanceof ApiError && thrown.status === 404)) setError(asError(thrown));
      });
  }, []);

  async function refresh() {
    setBusy(true);
    setError(null);
    try {
      setReport(await ops.refreshReport(setReport));
    } catch (thrown) {
      setError(asError(thrown));
    } finally {
      setBusy(false);
    }
  }

  const totals = report ? trainerTotals(report.rows).slice(0, 5) : [];
  const total = report ? report.rows.reduce((sum, row) => sum + row.visits, 0) : 0;
  return (
    <section>
      <h2>Звіт: відвідування за тренерами й годинами</h2>
      <p className="muted small">
        Рахує Spark з історії відвідувань (Parquet) і довідника тренерів; пакетна задача, кілька секунд. Попередній звіт лишається на екрані,
        доки новий не опублікований повністю.
      </p>
      <button type="button" onClick={() => void refresh()} disabled={busy}>
        {busy ? "Spark рахує…" : "Оновити звіт"}
      </button>
      {error && <ProblemView error={error} />}
      {report?.job.state === "failed" && <p className="problem">Задача завершилась помилкою; на екрані попередній звіт.</p>}
      {report?.report && (
        <>
          <table>
            <thead>
              <tr>
                <th>Тренер</th>
                <th>Відвідувань</th>
                <th>Годин</th>
              </tr>
            </thead>
            <tbody>
              {totals.map((t) => (
                <tr key={t.trainer_id}>
                  <td>{t.trainer_name}</td>
                  <td>{number(t.visits)}</td>
                  <td>{number(t.hours, 1)}</td>
                </tr>
              ))}
            </tbody>
          </table>
          <p className="muted small">
            Найпопулярніші п&apos;ять тренерів із {number(report.rows.length)} груп (тренер × година), усього {number(total)} відвідувань. Звіт{" "}
            {report.report.run}, набір «{report.report.dataset}», задача {number(report.report.seconds ?? 0, 1)} с.
          </p>
        </>
      )}
      {!report?.report && !busy && !error && <p className="muted">Звіт ще не рахувався.</p>}
    </section>
  );
}

/** Finalized 15-minute windows from the stream job: a window appears when the watermark has passed its end. */
export function LoadPanel() {
  const [panel, setPanel] = useState<Panel | null>(null);
  const [error, setError] = useState<ApiError | null>(null);

  useEffect(() => {
    let stopped = false;
    let timer: ReturnType<typeof setTimeout>;
    async function read() {
      try {
        const fresh = await ops.panel();
        if (stopped) return;
        setPanel(fresh);
        setError(null);
      } catch (thrown) {
        if (stopped) return;
        setError(asError(thrown));
      }
      timer = setTimeout(read, 5000);
    }
    void read();
    return () => {
      stopped = true;
      clearTimeout(timer);
    };
  }, []);

  const windows = panel ? panel.windows.slice(-8) : [];
  return (
    <section>
      <h2>Навантаження за 15-хвилинними вікнами</h2>
      <p className="muted small">
        Потокова задача Spark рахує входи й виходи за часом події. Вікно з&apos;являється тут лише після того, як водяний знак пройшов його
        кінець; «входів» і «виходів» — окремі лічильники, а не кількість людей у залі.
      </p>
      {error && <ProblemView error={error} />}
      {panel && windows.length === 0 && <p className="muted">Фіналізованих вікон ще немає.</p>}
      {windows.length > 0 && (
        <table>
          <thead>
            <tr>
              <th>Клуб</th>
              <th>Вікно</th>
              <th>Входів</th>
              <th>Виходів</th>
            </tr>
          </thead>
          <tbody>
            {windows.map((w) => (
              <tr key={`${w.club_id}-${w.window_start}`}>
                <td>{w.club_id}</td>
                <td>
                  {day(w.window_start)} {time(w.window_start)}–{time(w.window_end)}
                </td>
                <td>{w.in}</td>
                <td>{w.out}</td>
              </tr>
            ))}
          </tbody>
        </table>
      )}
    </section>
  );
}
