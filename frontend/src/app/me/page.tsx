"use client";

import Link from "next/link";
import { useEffect, useState } from "react";
import { ProblemView } from "@/components/problem";
import { useUserId } from "@/components/user";
import { api, ApiError, type Enrollment } from "@/lib/client";
import { formatMoment, formatMoney } from "@/lib/format";

function describe(e: Enrollment): string {
  switch (e.status) {
    case "enrolled":
      return "записано";
    case "waiting":
      return `у черзі, місце ${e.queue_position}`;
    case "offered":
      return e.offer_expires_at ? `місце запропоновано до ${formatMoment(e.offer_expires_at, e.gym_class.club.tz)}` : "місце запропоновано";
    case "expired":
      return "пропозиція минула";
    case "cancelled":
      return "скасовано";
    default:
      return e.status; // a state added by a newer server is shown as is
  }
}

export default function MyEnrollmentsPage() {
  const userId = useUserId();
  const [loaded, setLoaded] = useState<{ userId: string; result: Enrollment[] | ApiError } | null>(null);

  useEffect(() => {
    let stale = false;
    api.allEnrollments(userId).then(
      (items) => !stale && setLoaded({ userId, result: items }),
      (error: ApiError) => !stale && setLoaded({ userId, result: error }),
    );
    return () => {
      stale = true;
    };
  }, [userId]);

  const result = loaded?.userId === userId ? loaded.result : null;

  return (
    <>
      <h1>Мої записи</h1>
      {!result && <p className="muted">Завантаження…</p>}
      {result instanceof ApiError && <ProblemView error={result} />}
      {Array.isArray(result) && result.length === 0 && (
        <p className="muted">
          Записів ще немає. <Link href="/">Обрати тренування</Link>
        </p>
      )}
      {Array.isArray(result) && result.length > 0 && (
        <>
          <p className="muted small">Усього: {result.length}</p>
          <table>
            <thead>
              <tr>
                <th>Тренування</th>
                <th>Початок</th>
                <th>Клуб</th>
                <th>Стан</th>
                <th>Оплата</th>
              </tr>
            </thead>
            <tbody>
              {result.map((e) => (
                <tr key={e.id}>
                  <td>
                    <Link href={`/classes/${encodeURIComponent(e.class_id)}`}>{e.gym_class.title}</Link>
                  </td>
                  <td>{formatMoment(e.gym_class.starts_at, e.gym_class.club.tz)}</td>
                  <td>{e.gym_class.club.name}</td>
                  <td>{describe(e)}</td>
                  <td>{e.payment === "membership" ? "абонемент" : formatMoney(e.price)}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </>
      )}
    </>
  );
}
