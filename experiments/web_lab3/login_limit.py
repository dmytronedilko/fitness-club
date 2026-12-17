"""Д3.3: guessing a password through both instances.

First 12 wrong passwords one after another, alternating app-a and app-b, then the right one. Then
100 wrong passwords for another user at the same moment. The limit is 5 failures per login.
"""

from collections import Counter
from concurrent.futures import ThreadPoolExecutor

from common import APP_A, APP_B, experiment, login, make_user, slug, write_csv, write_json

SEQUENTIAL, BURST, LIMIT = 12, 100, 5


def main() -> None:
    with experiment("login-limit") as (data, out, env):
        victim = make_user(data)
        rows = []
        for n in range(SEQUENTIAL):
            instance, base = (("app-a", APP_A), ("app-b", APP_B))[n % 2]
            response = login(victim, f"guess-{n}", base=base)
            rows.append(
                {
                    "attempt": n + 1,
                    "instance": instance,
                    "password": "неправильний",
                    "status": response.status_code,
                    "type": slug(response),
                    "retry_after": response.headers.get("retry-after", ""),
                }
            )
        right = login(victim)
        rows.append(
            {
                "attempt": SEQUENTIAL + 1,
                "instance": "app-a",
                "password": "правильний",
                "status": right.status_code,
                "type": slug(right),
                "retry_after": right.headers.get("retry-after", ""),
            }
        )
        bystander = login(make_user(data))

        target = make_user(data)
        with ThreadPoolExecutor(max_workers=BURST) as pool:
            codes = Counter(
                pool.map(lambda n: login(target, f"guess-{n}", base=(APP_A, APP_B)[n % 2]).status_code, range(BURST))
            )

        write_csv(out / "sequential.csv", rows)
        sequential = [row["status"] for row in rows[:SEQUENTIAL]]
        summary = {
            "environment": env,
            "limit": LIMIT,
            "sequential": {"checked": sequential.count(401), "refused": sequential.count(429)},
            "right_password_while_locked": right.status_code,
            "other_user_at_the_same_time": bystander.status_code,
            "burst": {"requests": BURST, "answers": {str(code): count for code, count in sorted(codes.items())}},
            "passed": sequential == [401] * LIMIT + [429] * (SEQUENTIAL - LIMIT)
            and right.status_code == 429
            and bystander.status_code == 200
            and codes == {401: LIMIT, 429: BURST - LIMIT},
        }
        write_json(out / "summary.json", summary)
        for row in rows:
            print(row)
        print(summary)


if __name__ == "__main__":
    main()
