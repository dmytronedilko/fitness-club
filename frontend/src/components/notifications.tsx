"use client";

/** Live notifications of the signed-in user: the channel with a ticket, history, reconnecting (Web lab 5, О5.4). */
import { useEffect, useRef, useState } from "react";
import { api, liveApi, liveUrl } from "@/lib/client";
import { formatMoment } from "@/lib/format";
import { LiveFeed, type LiveSocket, type LiveState, type Notification } from "@/lib/live";
import { notificationText, timeLeft } from "@/lib/messages";

const STATE_TEXT: Record<LiveState, string> = {
  connecting: "підключення…",
  live: "наживо",
  waiting: "зв'язок втрачено, підключаємося знову…",
  ended: "канал закрито (сеанс завершено)",
};

function openSocket(ticket: string): LiveSocket {
  const ws = new WebSocket(liveUrl(ticket));
  const socket: LiveSocket = { onopen: null, onmessage: null, onclose: null, close: (code) => ws.close(code) };
  ws.onopen = () => socket.onopen?.();
  ws.onmessage = (event) => socket.onmessage?.(String(event.data));
  ws.onclose = (event) => socket.onclose?.(event.code);
  return socket;
}

function useNow(everyMs: number): number {
  const [now, setNow] = useState(() => Date.now());
  useEffect(() => {
    const id = setInterval(() => setNow(Date.now()), everyMs);
    return () => clearInterval(id);
  }, [everyMs]);
  return now;
}

export function Notifications({ userId, onNew }: { userId: string; onNew: () => void }) {
  const [view, setView] = useState<{ state: LiveState; items: Notification[]; resets: number }>({
    state: "connecting",
    items: [],
    resets: 0,
  });
  const lastApplied = useRef(0);
  const refresh = useRef(onNew);
  useEffect(() => {
    refresh.current = onNew;
  });
  const now = useNow(1000);

  useEffect(() => {
    const feed = new LiveFeed(liveApi(api), { open: openSocket });
    lastApplied.current = 0;
    const stopListening = feed.onChange(() => {
      setView({ state: feed.state, items: feed.items, resets: feed.stats.resets });
      if (feed.applied > lastApplied.current) {
        // the list of enrollments follows what the notification says has happened
        if (lastApplied.current > 0 || feed.items.length > 0) refresh.current();
        lastApplied.current = feed.applied;
      }
    });
    void feed.start();
    return () => {
      stopListening();
      feed.stop();
    };
  }, [userId]);

  const newest = [...view.items].reverse().slice(0, 8);
  return (
    <section aria-label="Сповіщення">
      <h2>Сповіщення</h2>
      <p className="muted small">Канал: {STATE_TEXT[view.state]}</p>
      {view.resets > 0 && (
        <p className="muted small">Старіші сповіщення вже не зберігаються, показано актуальний стан.</p>
      )}
      {newest.length === 0 && <p className="muted">Сповіщень ще немає.</p>}
      <ul>
        {newest.map((n) => {
          const until = typeof n.payload.offer_expires_at === "string" ? n.payload.offer_expires_at : null;
          const left = n.kind === "seat.offered" && until ? timeLeft(until, now) : null;
          return (
            <li key={n.pos}>
              {notificationText(n.kind, left ?? undefined)}{" "}
              <span className="muted small">{formatMoment(n.created_at, "Europe/Kyiv")}</span>
            </li>
          );
        })}
      </ul>
    </section>
  );
}
