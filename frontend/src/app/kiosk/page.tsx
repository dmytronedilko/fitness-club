"use client";

import { useState } from "react";
import { ProblemView } from "@/components/problem";
import { StaffOnly } from "@/components/user";
import { ApiError } from "@/lib/client";
import { DEMO_CLUBS, DEMO_MEMBERS, describe, ops, type Direction, type Entry } from "@/lib/ops";

const TONE: Record<Entry["state"], string> = {
  queued: "pending",
  processing: "pending",
  done: "success",
  rejected: "problem",
  failed: "problem",
};

export default function KioskPage() {
  return (
    <StaffOnly>
      <Kiosk />
    </StaffOnly>
  );
}

function Kiosk() {
  const [clubId, setClubId] = useState(DEMO_CLUBS[0].id);
  const [memberId, setMemberId] = useState(DEMO_MEMBERS[0].id);
  const [busy, setBusy] = useState(false);
  const [entry, setEntry] = useState<Entry | null>(null);
  const [error, setError] = useState<ApiError | null>(null);

  async function pass(direction: Direction) {
    setBusy(true);
    setEntry(null);
    setError(null);
    try {
      await ops.pass({ club_id: clubId, member_id: memberId, direction }, setEntry);
    } catch (thrown) {
      if (!(thrown instanceof ApiError)) throw thrown;
      setError(thrown);
    } finally {
      setBusy(false);
    }
  }

  return (
    <>
      <h1>Турнікет</h1>
      <div className="kiosk">
        <label>
          <span className="muted">Клуб</span>
          <select value={clubId} disabled={busy} onChange={(event) => setClubId(event.target.value)}>
            {DEMO_CLUBS.map((club) => (
              <option key={club.id} value={club.id}>
                {club.name}
              </option>
            ))}
          </select>
        </label>
        <label>
          <span className="muted">Абонемент (замість зчитувача картки)</span>
          <select value={memberId} disabled={busy} onChange={(event) => setMemberId(event.target.value)}>
            {DEMO_MEMBERS.map((user) => (
              <option key={user.id} value={user.id}>
                {user.name}
              </option>
            ))}
          </select>
        </label>
        <div className="actions">
          <button disabled={busy} onClick={() => pass("in")}>
            Вхід
          </button>
          <button disabled={busy} onClick={() => pass("out")}>
            Вихід
          </button>
        </div>
      </div>

      {entry && (
        <div className={TONE[entry.state]} role="status" style={{ marginTop: 16, maxWidth: 420 }}>
          {describe(entry)}
        </div>
      )}
      {error && <ProblemView error={error} />}
      {error?.retryAfter != null && <p className="muted small">Сервер радить повторити через {error.retryAfter} с.</p>}
    </>
  );
}
