"""О3.3: the main operation with a valid session cookie, from different origins.

Every request is complete and would create an enrollment; only Origin and Sec-Fetch-Site differ.
After each one the database is asked whether an enrollment or an idempotency key appeared.
"""

import uuid

import httpx
from common import WEB, auth, experiment, make_user, slug, write_csv, write_json

CASES = [
    ("наш клієнт", "http://localhost:8081", "same-site", 201),
    ("клієнт без браузера", None, None, 201),
    ("сторінка на іншому порту", "http://localhost:8082", "same-site", 403),
    ("сторінка іншого сайту", "http://127.0.0.1:8082", "cross-site", 403),
    ("чужий домен, старий браузер", "http://evil.example", None, 403),
    ("пісочниця iframe", "null", "cross-site", 403),
    ("схожий origin", "http://localhost:8081.evil.example", None, 403),
    ("без Origin, same-site", None, "same-site", 403),
    ("без Origin, cross-site", None, "cross-site", 403),
    ("наш Origin, але cross-site", "http://localhost:8081", "cross-site", 403),
]


def main() -> None:
    with experiment("csrf") as (data, out, env):
        rows = []
        for name, origin, site, expected in CASES:
            user, class_id = make_user(data), data.gym_class(capacity=5)
            headers = auth(user) | {"Idempotency-Key": str(uuid.uuid4())}
            if origin is not None:
                headers["Origin"] = origin
            if site is not None:
                headers["Sec-Fetch-Site"] = site
            response = httpx.post(f"{WEB}/v1/enrollments", json={"class_id": class_id}, headers=headers, timeout=15)
            enrollments = data.db.execute("SELECT count(*) FROM enrollment WHERE class_id = %s", (class_id,)).fetchone()[0]
            keys = data.db.execute("SELECT count(*) FROM idempotency_key WHERE user_id = %s", (user,)).fetchone()[0]
            rows.append(
                {
                    "case": name,
                    "origin": origin or "—",
                    "sec_fetch_site": site or "—",
                    "expected": expected,
                    "status": response.status_code,
                    "type": slug(response),
                    "enrollments": enrollments,
                    "idempotency_keys": keys,
                    "allow_origin": response.headers.get("access-control-allow-origin", "—"),
                }
            )

        preflights = []
        for origin in ("http://localhost:8081", "http://localhost:8082", "http://evil.example"):
            response = httpx.options(
                f"{WEB}/v1/enrollments",
                headers={
                    "Origin": origin,
                    "Access-Control-Request-Method": "POST",
                    "Access-Control-Request-Headers": "content-type,idempotency-key",
                },
            )
            preflights.append(
                {
                    "origin": origin,
                    "status": response.status_code,
                    "allow_origin": response.headers.get("access-control-allow-origin", "—"),
                    "allow_credentials": response.headers.get("access-control-allow-credentials", "—"),
                }
            )

        write_csv(out / "requests.csv", rows)
        write_csv(out / "preflight.csv", preflights)
        allowed_origins = {row["origin"] for row in preflights if row["allow_origin"] != "—"}
        summary = {
            "environment": env,
            "requests": len(rows),
            "passed": all(
                row["status"] == row["expected"] and row["enrollments"] == row["idempotency_keys"] == (row["expected"] == 201)
                for row in rows
            )
            and allowed_origins == {"http://localhost:8081"},
        }
        write_json(out / "summary.json", summary)
        for row in rows:
            print(f"{row['status']}  {row['case']:28} {row['origin']:36} {row['sec_fetch_site']:10} rows={row['enrollments']}")
        for row in preflights:
            print("OPTIONS", row)


if __name__ == "__main__":
    main()
