"use client";

/** Who the visitor is. Until lab 3 there is no login: one of the demo users is chosen here. */
import { useSyncExternalStore } from "react";

export const DEMO_USERS = [
  { id: "u-visitor1", name: "Олена Коваль" },
  { id: "u-visitor2", name: "Андрій Мельник" },
];

const KEY = "fitclub.user";
const listeners = new Set<() => void>();

function subscribe(listener: () => void) {
  listeners.add(listener);
  return () => listeners.delete(listener);
}

function read(): string {
  const stored = window.localStorage.getItem(KEY);
  return DEMO_USERS.some((u) => u.id === stored) ? stored! : DEMO_USERS[0].id;
}

export function useUserId(): string {
  return useSyncExternalStore(subscribe, read, () => DEMO_USERS[0].id);
}

export function UserSwitcher() {
  const userId = useUserId();
  return (
    <label className="user">
      <span className="muted">Користувач</span>
      <select
        value={userId}
        onChange={(event) => {
          window.localStorage.setItem(KEY, event.target.value);
          listeners.forEach((listener) => listener());
        }}
      >
        {DEMO_USERS.map((user) => (
          <option key={user.id} value={user.id}>
            {user.name}
          </option>
        ))}
      </select>
    </label>
  );
}
