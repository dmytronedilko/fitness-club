"""Д3.2: login through a real Keycloak (profile `extras`), as a browser would do it.

The script starts Keycloak with the realm from deploy/keycloak/, walks through the redirects with an
HTTP client that keeps cookies, fills in the provider's login form with the test users of that realm,
and checks what FitClub made of it. Keycloak is stopped at the end.
"""

import html
import json
import re
import time
from urllib.parse import parse_qs, urlparse

import httpx
from common import APP_B, REPO, WEB, experiment, sh, slug, write_csv, write_json

ISSUER = "http://localhost:8180/realms/project"
COMPOSE = ("docker", "compose", "--profile", "core", "--profile", "extras")


def realm_users() -> dict[str, str]:
    realm = json.loads((REPO / "deploy/keycloak/realm-project.json").read_text())
    return {u["username"]: u["credentials"][0]["value"] for u in realm["users"]}


def wait_for_keycloak() -> float:
    started = time.monotonic()
    while time.monotonic() - started < 240:
        try:
            if httpx.get(f"{ISSUER}/.well-known/openid-configuration", timeout=2).status_code == 200:
                return time.monotonic() - started
        except httpx.HTTPError:
            pass
        time.sleep(1)
    raise RuntimeError("Keycloak did not start in 240 s")


def walk_to_callback(browser: httpx.Client, username: str, password: str) -> str:
    """Start the login at FitClub, pass the provider's form, return the callback URL with code and state."""
    start = browser.get(f"{WEB}/v1/auth/oidc/login")
    assert start.status_code == 302, start.text
    query = parse_qs(urlparse(start.headers["location"]).query)
    assert query["code_challenge_method"] == ["S256"] and query["nonce"] and query["state"]
    page = browser.get(start.headers["location"])
    page.raise_for_status()
    action = re.search(r'action="([^"]+)"', page.text)
    assert action, "no login form on the page of the provider"
    # Keycloak marks its cookies Secure. A browser sends those to http://localhost, httpx does not.
    cookies = "; ".join(f"{name}={value}" for name, value in page.cookies.items())
    answer = browser.post(
        html.unescape(action.group(1)), data={"username": username, "password": password}, headers={"Cookie": cookies}
    )
    assert answer.status_code == 302, f"the provider answered {answer.status_code}"
    return answer.headers["location"]


def main() -> None:
    with experiment("oidc") as (data, out, env):
        users = realm_users()
        steps = []

        def step(name: str, expected: str, got: str) -> None:
            steps.append({"step": name, "expected": expected, "got": got})
            print(f"{'ok ' if expected == got else 'BAD'} {name}: {got}", flush=True)

        def me(browser: httpx.Client) -> str:
            response = browser.get(f"{APP_B}/v1/me")
            return f"200 {response.json()['role']}" if response.status_code == 200 else str(response.status_code)

        sh(*COMPOSE, "up", "-d", "--no-deps", "keycloak")
        try:
            startup = wait_for_keycloak()
            with httpx.Client(timeout=15) as browser:
                callback = walk_to_callback(browser, "user1", users["user1"])
                state_cookie = browser.cookies.get("oidc_state")
                done = browser.get(callback)
                step("user1: повернення від Keycloak", "303", str(done.status_code))
                step("user1: куди веде", "http://localhost:8081/", done.headers.get("location", ""))
                step("user1: GET /v1/me через app-b", "200 user", me(browser))
                replay = httpx.get(callback, cookies={"oidc_state": state_cookie}, timeout=15)
                step("та сама адреса повернення вдруге", "400 oidc-login-rejected", f"{replay.status_code} {slug(replay)}")
                logout = browser.post(f"{WEB}/v1/auth/logout")
                step("user1: вихід", "204", str(logout.status_code))
                step("user1: GET /v1/me після виходу", "401", me(browser))

            with httpx.Client(timeout=15) as browser:
                callback = walk_to_callback(browser, "staff1", users["staff1"])
                browser.get(callback)
                step("staff1: GET /v1/me", "200 staff", me(browser))
                browser.post(f"{WEB}/v1/auth/logout")

            with httpx.Client(timeout=15) as victim:
                callback = walk_to_callback(victim, "user1", users["user1"])
                foreign = httpx.get(callback, timeout=15)
                step("адреса повернення в іншому браузері", "400 oidc-login-rejected", f"{foreign.status_code} {slug(foreign)}")

            with httpx.Client(timeout=15) as browser:
                callback = walk_to_callback(browser, "user1", users["user1"])
                state = parse_qs(urlparse(callback).query)["state"][0]
                forged = browser.get(f"{WEB}/v1/auth/oidc/callback", params={"state": state, "code": "made-up-code"})
                step("справжній state, вигаданий code", "400 oidc-login-rejected", f"{forged.status_code} {slug(forged)}")

            rows = data.db.execute(
                "SELECT role, count(*) FROM app_user WHERE oidc_issuer = %s GROUP BY role ORDER BY role", (ISSUER,)
            ).fetchall()
            step("користувачі провайдера в базі", "staff=1, user=1", ", ".join(f"{role}={n}" for role, n in rows))
        finally:
            data.db.execute("DELETE FROM app_user WHERE oidc_issuer = %s", (ISSUER,))
            sh(*COMPOSE, "rm", "-sf", "keycloak")

        write_csv(out / "steps.csv", steps)
        summary = {
            "environment": env,
            "keycloak_image": "quay.io/keycloak/keycloak:26.8.1",
            "keycloak_ready_after_s": round(startup, 1),
            "steps": len(steps),
            "passed": all(row["expected"] == row["got"] for row in steps),
        }
        write_json(out / "summary.json", summary)


if __name__ == "__main__":
    main()
