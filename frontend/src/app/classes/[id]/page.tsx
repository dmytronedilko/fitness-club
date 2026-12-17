"use client";

import Link from "next/link";
import { use, useCallback, useEffect, useRef, useState } from "react";
import { ProblemView } from "@/components/problem";
import { LoginRequired, useSession } from "@/components/user";
import { api, ApiError, type Enrollment, type EnrollmentCreate, type GymClass } from "@/lib/client";
import { formatMoment, formatMoney } from "@/lib/format";
import { OutcomeUnknownError, withRetry } from "@/lib/retry";

export default function ClassPage({ params }: { params: Promise<{ id: string }> }) {
  const { id } = use(params);
  const session = useSession();
  const userId = session.state === "signed-in" ? session.me.id : null;
  const [gymClass, setGymClass] = useState<GymClass | null>(null);
  const [loadError, setLoadError] = useState<ApiError | null>(null);
  const [payment, setPayment] = useState<"membership" | "single">("membership");
  const [busy, setBusy] = useState(false);
  // the outcome belongs to the user who got it, so switching the user hides it
  const [outcome, setOutcome] = useState<{ userId: string; result: Enrollment | ApiError | OutcomeUnknownError } | null>(
    null,
  );
  const [attempt, setAttempt] = useState(1);
  // the operation whose answer is still unknown: asking again must reuse its key and body
  const pending = useRef<{ userId: string; key: string; body: EnrollmentCreate } | null>(null);

  const load = useCallback(() => api.gymClass(id).then(setGymClass, setLoadError), [id]);
  useEffect(() => {
    void load();
  }, [load]);

  function submit(onFull: EnrollmentCreate["on_full"]) {
    // a new click is a new operation and gets a new key
    if (!userId) return;
    pending.current = { userId, key: crypto.randomUUID(), body: { class_id: id, payment, on_full: onFull } };
    void send();
  }

  async function send() {
    const operation = pending.current;
    if (!operation) return;
    setBusy(true);
    setOutcome(null);
    setAttempt(1);
    try {
      const result = await withRetry(() => api.enrollOnce(operation.body, operation.key), setAttempt);
      pending.current = null;
      setOutcome({ userId: operation.userId, result });
    } catch (error) {
      if (!(error instanceof ApiError) && !(error instanceof OutcomeUnknownError)) throw error;
      if (error instanceof ApiError) pending.current = null;
      setOutcome({ userId: operation.userId, result: error });
    } finally {
      setBusy(false);
      await load();
    }
  }

  // only a failed first load replaces the page: a failed refresh must not hide the outcome of an action
  if (loadError && !gymClass) return <ProblemView error={loadError} />;
  if (!gymClass) return <p className="muted">Завантаження…</p>;

  const result = outcome && outcome.userId === userId ? outcome.result : null;
  const full = gymClass.free_seats === 0;
  // until the unknown result is settled, a new click would risk a second operation
  const unknown = result instanceof OutcomeUnknownError;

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

      {session.state === "anonymous" && <LoginRequired />}
      <fieldset disabled={busy} hidden={!userId}>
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

      {gymClass.cancelled && <p className="muted">Тренування скасовано.</p>}
      <p className="actions" hidden={!userId}>
        <button disabled={busy || unknown || gymClass.cancelled} onClick={() => submit("reject")}>
          Записатися
        </button>
        {(full || (result instanceof ApiError && result.slug === "class-full")) && (
          <button disabled={busy || unknown || gymClass.cancelled} onClick={() => submit("waitlist")}>
            Стати в чергу
          </button>
        )}
      </p>

      {busy && attempt > 1 && (
        <p className="muted" role="status">
          Відповіді немає, повторюю запит. Спроба {attempt}…
        </p>
      )}
      {result instanceof OutcomeUnknownError && (
        <div className="problem" role="alert">
          <strong>Результат невідомий.</strong>
          <div>
            Сервер не підтвердив запис після {result.attempts} спроб. Можливо, ви вже записані. Повторна перевірка
            безпечна: другого запису вона не створить.
          </div>
          <p className="actions">
            <button onClick={() => void send()}>Перевірити ще раз</button>
            <Link href="/me">Мої записи</Link>
          </p>
        </div>
      )}
      {result instanceof ApiError && <ProblemView error={result} />}
      {result && !(result instanceof ApiError) && !(result instanceof OutcomeUnknownError) && (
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
