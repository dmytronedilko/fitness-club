"""Who sends the request. Until lab 3 (accounts and sessions) it is the header X-User-Id with the id
of a user created beforehand. The owner of an object is always taken from here, never from a body."""

import re
from typing import Annotated

from fastapi import Depends, Header

from ..platform import db
from ..platform.problems import Problem

_ID = re.compile(r"[A-Za-z0-9_-]{1,128}")


async def current_user_id(x_user_id: Annotated[str | None, Header()] = None) -> str:
    if x_user_id is not None and _ID.fullmatch(x_user_id):
        async with db.connection() as conn:
            found = await (await conn.execute("SELECT 1 FROM app_user WHERE id = %s", (x_user_id,))).fetchone()
        if found:
            return x_user_id
    raise Problem(401, "unknown-user", "Unknown user", "Send X-User-Id with the id of an existing user")


UserId = Annotated[str, Depends(current_user_id)]
