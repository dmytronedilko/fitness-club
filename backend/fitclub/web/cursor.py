"""Opaque cursor of a list ordered by (created_at, id), newest first.

The cursor is the key of the last row of a page, not a page number: rows inserted meanwhile do not
shift the next page, and rows with equal created_at are told apart by id.
"""

import base64
import binascii
import json
import re
from datetime import datetime

from ..platform.problems import Problem

_ID = re.compile(r"[A-Za-z0-9_-]{1,128}")


def encode(created_at: datetime, row_id: str) -> str:
    raw = json.dumps([created_at.isoformat(), row_id], separators=(",", ":")).encode()
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode()


def decode(cursor: str) -> tuple[datetime, str]:
    """The key stored in the cursor; anything that encode() could not have produced is a 400."""
    try:
        raw = base64.b64decode(cursor + "=" * (-len(cursor) % 4), altchars=b"-_", validate=True)
        value = json.loads(raw)
        moment, row_id = value
        created_at = datetime.fromisoformat(moment)
        if created_at.utcoffset() is None or not _ID.fullmatch(row_id):
            raise ValueError
        if encode(created_at, row_id) != cursor:
            raise ValueError
    except (binascii.Error, ValueError, TypeError, RecursionError) as exc:
        raise Problem(400, "invalid-cursor", "Invalid cursor", "Use next_cursor of the previous page as is") from exc
    return created_at, row_id
