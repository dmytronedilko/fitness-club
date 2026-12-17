"use client";

/** Who is logged in. The answer comes from GET /v1/me; the session cookie itself is HttpOnly. */
import Link from "next/link";
import { usePathname } from "next/navigation";
import { useEffect, useSyncExternalStore } from "react";
import { api, ApiError, type Me } from "@/lib/client";

export type Session =
  | { state: "loading" }
  | { state: "anonymous" }
  | { state: "signed-in"; me: Me }
  | { state: "unreachable"; error: ApiError };

const LOADING: Session = { state: "loading" };
let current: Session = LOADING;
let generation = 0;
const listeners = new Set<() => void>();

function publish(session: Session) {
  current = session;
  listeners.forEach((listener) => listener());
}

function subscribe(listener: () => void) {
  listeners.add(listener);
  return () => {
    listeners.delete(listener);
  };
}

export async function refreshSession(): Promise<void> {
  const mine = ++generation; // an older answer must not overwrite a newer one
  try {
    const me = await api.me();
    if (mine === generation) publish({ state: "signed-in", me });
  } catch (error) {
    if (!(error instanceof ApiError)) throw error;
    if (mine === generation) publish(error.status === 401 ? { state: "anonymous" } : { state: "unreachable", error });
  }
}

export function useSession(): Session {
  return useSyncExternalStore(
    subscribe,
    () => current,
    () => LOADING,
  );
}

export function Navigation() {
  const session = useSession();
  const path = usePathname();
  // on every page change: the session may have ended meanwhile
  useEffect(() => {
    void refreshSession();
  }, [path]);

  async function logout() {
    try {
      await api.logout();
    } catch (error) {
      if (!(error instanceof ApiError)) throw error;
    }
    await refreshSession();
  }

  const staff = session.state === "signed-in" && session.me.role === "staff";
  return (
    <nav>
      <strong>FitClub</strong>
      <Link href="/">Розклад</Link>
      <Link href="/me">Мої записи</Link>
      {staff && (
        <>
          <Link href="/staff">Тренер</Link>
          <Link href="/admin">Адміністратор</Link>
          <Link href="/kiosk">Турнікет</Link>
        </>
      )}
      <Link href="/access">Перевірка доступу</Link>
      {session.state === "signed-in" && (
        <span className="user">
          <span>
            {session.me.name} <span className="muted">({staff ? "тренер" : "відвідувач"})</span>
          </span>
          <button onClick={() => void logout()}>Вийти</button>
        </span>
      )}
      {session.state === "anonymous" && (
        <span className="user">
          <Link href="/login">Увійти</Link>
        </span>
      )}
    </nav>
  );
}

/** Shown instead of a page that needs a session. */
export function LoginRequired() {
  return (
    <p>
      Щоб продовжити, <Link href="/login">увійдіть</Link>.
    </p>
  );
}

/** Pages of the staff. This only decides what to draw: every request is checked by the server. */
export function StaffOnly({ children }: { children: React.ReactNode }) {
  const session = useSession();
  if (session.state === "loading") return <p className="muted">Завантаження…</p>;
  if (session.state === "anonymous") return <LoginRequired />;
  if (session.state === "signed-in" && session.me.role !== "staff") return <p>Цей розділ для персоналу клубу.</p>;
  if (session.state === "unreachable") return <p className="muted">Немає зв&apos;язку із сервером.</p>;
  return children;
}
