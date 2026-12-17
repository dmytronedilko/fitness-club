"use client";

import Link from "next/link";
import { useEffect, useState } from "react";
import { ProblemView } from "@/components/problem";
import { api, ApiError, type GymClass } from "@/lib/client";
import { formatMoment, formatMoney } from "@/lib/format";

export default function SchedulePage() {
  const [classes, setClasses] = useState<GymClass[] | null>(null);
  const [error, setError] = useState<ApiError | null>(null);

  useEffect(() => {
    api.classes().then(setClasses, setError);
  }, []);

  return (
    <>
      <h1>Розклад тренувань</h1>
      {error && <ProblemView error={error} />}
      {!classes && !error && <p className="muted">Завантаження…</p>}
      {classes?.length === 0 && <p className="muted">Найближчих тренувань немає.</p>}
      <ul className="cards">
        {classes?.map((c) => (
          <li key={c.id}>
            <Link href={`/classes/${encodeURIComponent(c.id)}`} className="card">
              <strong>{c.title}</strong>
              <span>
                {formatMoment(c.starts_at, c.club.tz)} · {c.duration_min} хв · {c.club.name}
              </span>
              <span className="muted">
                {c.trainer.name} · разове заняття {formatMoney(c.price)}
              </span>
              <span className={c.free_seats > 0 ? "seats" : "seats full"}>
                {c.cancelled
                  ? "скасовано"
                  : c.free_seats > 0
                    ? `вільно ${c.free_seats} з ${c.capacity}`
                    : `місць немає · у черзі: ${c.waiting}`}
              </span>
            </Link>
          </li>
        ))}
      </ul>
    </>
  );
}
