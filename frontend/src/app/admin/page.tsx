"use client";

import { useEffect, useState } from "react";
import { ProblemView } from "@/components/problem";
import { LoadPanel, VisitsReport } from "@/components/analytics";
import { NoShows, StaysHistogram, VisitsForecast } from "@/components/forecasts";
import { StaffOnly } from "@/components/user";
import { ApiError } from "@/lib/client";
import { DEMO_CLUBS, ops, type ClubLoad } from "@/lib/ops";

const REFRESH_MS = 2000;

export default function AdminPage() {
  return (
    <StaffOnly>
      <Admin />
    </StaffOnly>
  );
}

function Admin() {
  const [loads, setLoads] = useState<ClubLoad[] | null>(null);
  const [error, setError] = useState<ApiError | null>(null);

  useEffect(() => {
    let stopped = false;
    let timer: ReturnType<typeof setTimeout>;
    // the next read is scheduled after the previous one has answered, so slow answers do not pile up
    async function refresh() {
      try {
        const fresh = await Promise.all(DEMO_CLUBS.map((club) => ops.clubLoad(club.id)));
        if (stopped) return;
        setLoads(fresh);
        setError(null);
      } catch (thrown) {
        if (stopped) return;
        setError(thrown instanceof ApiError ? thrown : new ApiError(0, "unknown", String(thrown), null, null));
      }
      timer = setTimeout(refresh, REFRESH_MS);
    }
    void refresh();
    return () => {
      stopped = true;
      clearTimeout(timer);
    };
  }, []);

  return (
    <>
      <h1>Адміністратор</h1>
      <h2>Заповненість залів</h2>
      {error && <ProblemView error={error} />}
      {!loads && !error && <p className="muted">Завантаження…</p>}
      {loads && (
        <ul className="loads">
          {loads.map((load) => (
            <li key={load.club_id} className="load">
              <header>
                <strong>{DEMO_CLUBS.find((club) => club.id === load.club_id)?.name ?? load.club_id}</strong>
                <span>
                  {load.inside} з {load.capacity}
                </span>
              </header>
              <div className="bar" role="progressbar" aria-valuemin={0} aria-valuemax={load.capacity} aria-valuenow={load.inside}>
                <span
                  className={load.inside >= load.capacity ? "full" : ""}
                  style={{ width: `${Math.min(100, (100 * load.inside) / load.capacity)}%` }}
                />
              </div>
              <div className="muted small">
                входів {load.admitted} · виходів {load.left} ·{" "}
                {load.invariant_ok ? "лічильник збігається з журналом" : "лічильник розходиться з журналом!"}
              </div>
            </li>
          ))}
        </ul>
      )}
      <p className="muted small">Оновлюється кожні {REFRESH_MS / 1000} с. Дані веде частина DPC (процес compute).</p>
      <VisitsForecast />
      <StaysHistogram />
      <NoShows />
      <VisitsReport />
      <LoadPanel />
    </>
  );
}
