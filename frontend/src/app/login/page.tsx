"use client";

import { useRouter } from "next/navigation";
import { useState } from "react";
import { ProblemView } from "@/components/problem";
import { refreshSession } from "@/components/user";
import { api, API_URL, ApiError } from "@/lib/client";

export default function LoginPage() {
  const router = useRouter();
  const [login, setLogin] = useState("");
  const [password, setPassword] = useState("");
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<ApiError | null>(null);

  async function submit(event: React.FormEvent) {
    event.preventDefault();
    setBusy(true);
    setError(null);
    try {
      await api.login(login, password);
      setPassword("");
      await refreshSession();
      router.push("/");
    } catch (caught) {
      if (!(caught instanceof ApiError)) throw caught;
      setError(caught);
    } finally {
      setBusy(false);
    }
  }

  return (
    <>
      <h1>Вхід</h1>
      <form className="login" onSubmit={(event) => void submit(event)}>
        <label>
          Логін
          <input value={login} onChange={(e) => setLogin(e.target.value)} autoComplete="username" required />
        </label>
        <label>
          Пароль
          <input
            type="password"
            value={password}
            onChange={(e) => setPassword(e.target.value)}
            autoComplete="current-password"
            required
          />
        </label>
        <p className="actions">
          <button disabled={busy}>Увійти</button>
          <a href={`${API_URL}/v1/auth/oidc/login`}>Увійти через Keycloak</a>
        </p>
      </form>
      {error && <ProblemView error={error} />}
    </>
  );
}
