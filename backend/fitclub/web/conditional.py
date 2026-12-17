"""ETag of an enrollment and the If-Match precondition (Web lab 2, Д2.4)."""

import re

from ..platform.problems import Problem

_TAG = re.compile(r'"([1-9][0-9]{0,8})"')


def etag(version: int) -> str:
    return f'"{version}"'


def required_versions(if_match: str | None) -> list[int] | None:
    """Versions the client accepts to change, or None for `*` (any version).

    No header is a 428. Tags that cannot be ours (weak, unquoted, not a number) match nothing,
    so the list may come back empty and the write answers 412.
    """
    if if_match is None:
        raise Problem(
            428, "precondition-required", "If-Match is required", "Send the ETag of the enrollment you are changing"
        )
    if if_match.strip() == "*":
        return None
    return [int(m.group(1)) for tag in if_match.split(",") if (m := _TAG.fullmatch(tag.strip()))]
