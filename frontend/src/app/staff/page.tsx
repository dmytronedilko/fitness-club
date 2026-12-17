"use client";

import { useEffect, useState } from "react";
import { ProblemView } from "@/components/problem";
import { LoginRequired, useSession } from "@/components/user";
import { api, ApiError, type GymClass } from "@/lib/client";
import { formatMoment } from "@/lib/format";

export default function StaffPage() {
  const session = useSession();
  const [classes, setClasses] = useState<GymClass[] | null>(null);
  const [error, setError] = useState<ApiError | null>(null);
  // cancelling a class cannot be undone, so it takes a second click
  const [confirming, setConfirming] = useState<string | null>(null);
  const [busy, setBusy] = useState(false);
  const [revision, setRevision] = useState(0);

  useEffect(() => {
    let stale = false;
    api.classes().then(
      (items) => !stale && setClasses(items),
      (caught: ApiError) => !stale && setError(caught),
    );
    return () => {
      stale = true;
    };
  }, [revision]);

  async function close(id: string) {
    setBusy(true);
    setError(null);
    try {
      await api.closeClass(id);
    } catch (caught) {
      if (!(caught instanceof ApiError)) throw caught;
      setError(caught);
    } finally {
      setConfirming(null);
      setRevision((n) => n + 1);
      setBusy(false);
    }
  }

  if (session.state === "loading") return <p className="muted">Завантаження…</p>;
  if (session.state === "anonymous") return <LoginRequired />;
  if (session.state === "unreachable") return <ProblemView error={session.error} />;
  if (session.me.role !== "staff") return <p>Цей розділ для тренерів.</p>;

  const mine = classes?.filter((c) => c.trainer.id === session.me.id);
  return (
    <>
      <h1>Мої тренування</h1>
      {error && <ProblemView error={error} />}
      {!mine && !error && <p className="muted">Завантаження…</p>}
      {mine?.length === 0 && <p className="muted">У вас немає майбутніх тренувань.</p>}
      {mine && mine.length > 0 && (
        <table>
          <thead>
            <tr>
              <th>Тренування</th>
              <th>Початок</th>
              <th>Клуб</th>
              <th>Записано</th>
              <th>У черзі</th>
              <th>Дії</th>
            </tr>
          </thead>
          <tbody>
            {mine.map((c) => (
              <tr key={c.id}>
                <td>{c.title}</td>
                <td>{formatMoment(c.starts_at, c.club.tz)}</td>
                <td>{c.club.name}</td>
                <td>
                  {c.enrolled} з {c.capacity}
                </td>
                <td>{c.waiting}</td>
                <td className="row-actions">
                  {c.cancelled ? (
                    <span className="muted">скасовано</span>
                  ) : confirming === c.id ? (
                    <>
                      <button disabled={busy} onClick={() => void close(c.id)}>
                        Так, скасувати
                      </button>
                      <button disabled={busy} onClick={() => setConfirming(null)}>
                        Ні
                      </button>
                    </>
                  ) : (
                    <button disabled={busy} onClick={() => setConfirming(c.id)}>
                      Скасувати тренування
                    </button>
                  )}
                </td>
              </tr>
            ))}
          </tbody>
        </table>
      )}
    </>
  );
}
