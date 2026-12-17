"use client";

/** О3.4: what the server answers when somebody asks for what is not theirs. Nothing is hidden here on purpose. */
import { useState } from "react";
import { useSession } from "@/components/user";
import { api, ApiError } from "@/lib/client";
import { messageFor } from "@/lib/messages";

function useAttempt() {
  const [answer, setAnswer] = useState<string | null>(null);
  async function run(action: () => Promise<unknown>) {
    setAnswer("…");
    try {
      setAnswer(`200: ${JSON.stringify(await action())}`);
    } catch (error) {
      if (!(error instanceof ApiError)) throw error;
      setAnswer(`${error.status} ${error.slug}: ${messageFor(error.slug)}`);
    }
  }
  return [answer, run] as const;
}

export default function AccessPage() {
  const session = useSession();
  const [id, setId] = useState("");
  const [objectAnswer, askObject] = useAttempt();
  const [staffAnswer, askStaff] = useAttempt();
  const staff = session.state === "signed-in" && session.me.role === "staff";

  return (
    <>
      <h1>Перевірка доступу</h1>
      <p className="muted">
        Ця сторінка надсилає запити, яких звичайний інтерфейс не робить. Рішення щоразу приймає сервер.
      </p>

      <h2>Чужий запис</h2>
      <p>Введіть ідентифікатор запису іншого відвідувача або вигаданий: відповідь має бути однакова.</p>
      <form
        className="actions"
        onSubmit={(event) => {
          event.preventDefault();
          void askObject(() => api.getEnrollment(id));
        }}
      >
        <input value={id} onChange={(e) => setId(e.target.value)} aria-label="Ідентифікатор запису" required />
        <button>Прочитати запис</button>
      </form>
      {objectAnswer && (
        <p role="status">
          <code>{objectAnswer}</code>
        </p>
      )}

      <h2>Функція тренера</h2>
      {staff ? (
        <p>Ви тренер, для вас ця дія справжня: вона є в розділі «Тренер».</p>
      ) : (
        <>
          <p>Спроба скасувати тренування «Стретчинг» без ролі тренера.</p>
          <p className="actions">
            <button onClick={() => void askStaff(() => api.closeClass("class-stretching"))}>
              Скасувати тренування
            </button>
          </p>
          {staffAnswer && (
            <p role="status">
              <code>{staffAnswer}</code>
            </p>
          )}
        </>
      )}
    </>
  );
}
