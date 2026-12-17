"""Д3.1: how long a JWT keeps working after logout, without and with revocation.

For each mode: the instances are recreated, a token with a 30 s lifetime is issued, the client logs out
with it 5 s later, and GET /v1/me is asked with the same token every second on both instances until
the token is well past its expiry.
"""

import time

import httpx
from common import APP_A, APP_B, experiment, login, make_user, restart, write_csv, write_json

TTL_S, LOGOUT_AT_S, WATCH_S = 30, 5, 38


def observe(user: str, mode: str) -> list[dict]:
    issued = login(user, path="token")
    issued.raise_for_status()
    headers = {"Authorization": f"Bearer {issued.json()['access_token']}"}
    started = time.monotonic()
    rows, logged_out = [], False
    for second in range(WATCH_S + 1):
        time.sleep(max(0.0, started + second - time.monotonic()))
        if second == LOGOUT_AT_S and not logged_out:
            httpx.post(f"{APP_A}/v1/auth/logout", headers=headers).raise_for_status()
            logged_out = True
        for instance, base in (("app-a", APP_A), ("app-b", APP_B)):
            status = httpx.get(f"{base}/v1/me", headers=headers, timeout=5).status_code
            rows.append(
                {"revocation": mode, "second": round(time.monotonic() - started, 2), "instance": instance, "status": status}
            )
    return rows


def main() -> None:
    with experiment("jwt-revocation") as (data, out, env):
        user = make_user(data)
        rows, modes = [], {}
        try:
            for mode in ("off", "on"):
                restart(JWT_REVOCATION=mode, JWT_TTL_S=TTL_S)
                observed = observe(user, mode)
                rows += observed
                accepted_after = [r["second"] for r in observed if r["status"] == 200 and r["second"] > LOGOUT_AT_S]
                modes[mode] = {
                    "requests": len(observed),
                    "accepted_after_logout": len(accepted_after),
                    "last_accepted_s": max(r["second"] for r in observed if r["status"] == 200),
                    "first_refused_s": min(r["second"] for r in observed if r["status"] == 401),
                }
                print(mode, modes[mode], flush=True)
        finally:
            restart()
        write_csv(out / "timeline.csv", rows)
        summary = {
            "environment": env,
            "token_ttl_s": TTL_S,
            "logout_at_s": LOGOUT_AT_S,
            "modes": modes,
            "passed": modes["off"]["last_accepted_s"] > TTL_S - 3
            and modes["on"]["accepted_after_logout"] == 0
            and all(m["last_accepted_s"] <= TTL_S + 1 for m in modes.values()),
        }
        write_json(out / "summary.json", summary)


if __name__ == "__main__":
    main()
