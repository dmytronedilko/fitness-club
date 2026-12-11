#!/usr/bin/env python3
"""Minimal Python client for the Web lab, independent of the Next.js interface."""
import argparse
import getpass
import json
import sys
from decimal import Decimal
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import Request, urlopen
from uuid import uuid4


class Api:
    def __init__(self, base):
        self.base = base.rstrip("/")
        self.token = None

    def request(self, path, body=None, headers=None):
        common = {"Accept": "application/json, application/problem+json", **(headers or {})}
        if self.token:
            common["Authorization"] = "Bearer " + self.token
        data = None
        if body is not None:
            common["Content-Type"] = "application/json"
            data = json.dumps(body).encode()
        with urlopen(Request(self.base + path, data=data, headers=common), timeout=10) as response:
            if response.status == 204:
                return None
            return json.load(response)

    def enrollments(self):
        cursor = None
        while True:
            parameters = {"limit": 20}
            if cursor is not None:
                parameters["cursor"] = cursor
            page = self.request("/v1/enrollments?" + urlencode(parameters))
            yield from page["items"]
            cursor = page.get("next_cursor")
            if not cursor:
                break


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--url", default="http://localhost:8080")
    parser.add_argument("--login", default="anna")
    parser.add_argument("--enroll", metavar="CLASS_ID")
    options = parser.parse_args()
    api = Api(options.url)
    try:
        for item in api.request("/v1/classes")["items"]:
            price = (Decimal(item["price_minor"]) / Decimal(100)).quantize(Decimal("0.01"))
            print(item["id"], item["title"], item["starts_at"], f"{price} {item['currency']}")
        if not options.enroll:
            return 0
        api.token = api.request("/v1/auth/login", {
            "login": options.login, "password": getpass.getpass("Пароль: "),
        })["token"]
        try:
            record = api.request("/v1/enrollments", {"class_id": options.enroll},
                                 {"Idempotency-Key": str(uuid4())})
            print("Запис:", record["id"], record["status"])
            for item in api.enrollments():
                print(item["id"], item["class_id"], item["status"])
        finally:
            api.request("/v1/auth/logout", {})
    except HTTPError as error:
        try:
            detail = json.load(error).get("detail", error.reason)
        except (ValueError, AttributeError):
            detail = error.reason
        print(f"HTTP {error.code}: {detail}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
