"use client";

import Link from "next/link";
import { use, useCallback, useEffect, useState } from "react";
import { ProblemView } from "@/components/problem";
import { useUserId } from "@/components/user";
import { api, ApiError, type Enrollment, type EnrollmentCreate, type GymClass } from "@/lib/client";
import { formatMoment, formatMoney } from "@/lib/format";

export default function ClassPage({ params }: { params: Promise<{ id: string }> }) {
  const { id } = use(params);
  const userId = useUserId();
  const [gymClass, setGymClass] = useState<GymClass | null>(null);
  const [loadError, setLoadError] = useState<ApiError | null>(null);
  const [payment, setPayment] = useState<"membership" | "single">("membership");
  const [busy, setBusy] = useState(false);
  // the outcome belongs to the user who got it, so switching the user hides it
  const [outcome, setOutcome] = useState<{ userId: string; result: Enrollment | ApiError } | null>(null);

  const load = useCallback(() => api.gymClass(id).then(setGymClass, setLoadError), [id]);
  useEffect(() => {
    void load();
  }, [load]);

  async function submit(onFull: EnrollmentCreate["on_full"]) {
    setBusy(true);
    setOutcome(null);
    try {
      setOutcome({ userId, result: await api.enroll(userId, { class_id: id, payment, on_full: onFull }) });
    } catch (error) {
      if (!(error instanceof ApiError)) throw error;
      setOutcome({ userId, result: error });
    } finally {
      await load();
      setBusy(false);
    }
  }

  if (loadError) return <ProblemView error={loadError} />;
  if (!gymClass) return <p className="muted">Завантаження…</p>;

  const result = outcome?.userId === userId ? outcome.result : null;
  const full = gymClass.free_seats === 0;

  return (
    <>
      <p>
        <Link href="/">← Розклад</Link>
      </p>
      <h1>{gymClass.title}</h1>
      <dl>
        <dt>Початок</dt>
        <dd>{formatMoment(gymClass.starts_at, gymClass.club.tz)}</dd>
        <dt>Тривалість</dt>
        <dd>{gymClass.duration_min} хв</dd>
        <dt>Клуб</dt>
        <dd>{gymClass.club.name}</dd>
        <dt>Тренер</dt>
        <dd>{gymClass.trainer.name}</dd>
        <dt>Місця</dt>
        <dd>
          записано {gymClass.enrolled} з {gymClass.capacity}, вільно {gymClass.free_seats}, у черзі {gymClass.waiting}
        </dd>
      </dl>

      <fieldset disabled={busy}>
        <legend>Оплата</legend>
        <label>
          <input type="radio" name="payment" checked={payment === "membership"} onChange={() => setPayment("membership")} />
          заняття з абонемента
        </label>
        <label>
          <input type="radio" name="payment" checked={payment === "single"} onChange={() => setPayment("single")} />
          разове заняття, {formatMoney(gymClass.price)}
        </label>
      </fieldset>

      <p className="actions">
        <button disabled={busy || gymClass.cancelled} onClick={() => submit("reject")}>
          Записатися
        </button>
        {(full || (result instanceof ApiError && result.slug === "class-full")) && (
          <button disabled={busy || gymClass.cancelled} onClick={() => submit("waitlist")}>
            Стати в чергу
          </button>
        )}
      </p>

      {result instanceof ApiError && <ProblemView error={result} />}
      {result && !(result instanceof ApiError) && (
        <div className="success" role="status">
          <strong>
            {result.status === "waiting" ? `Ви в черзі, ваше місце: ${result.queue_position}.` : "Ви записані."}
          </strong>
          <div>
            <Link href="/me">Мої записи</Link>
          </div>
        </div>
      )}
    </>
  );
}
