"""How a gateway asks whether the session of a connection is still alive (Web lab 5, О5.1).

A reference is `session:<sha256 of the cookie token>` or `jwt:<jti>`: it is written into the ticket when the ticket is
given and named by the logout signal. The gateways do not import the web package, they only need this SQL.
"""

import hashlib


def hash_of(secret: str) -> str:
    return hashlib.sha256(secret.encode()).hexdigest()


# An SQL boolean for the named parameter %(ref)s: a cookie session exists and has not ended, a JWT is not revoked.
ALIVE = """(CASE WHEN %(ref)s LIKE 'session:%%'
      THEN EXISTS (SELECT 1 FROM session s WHERE s.token_hash = substr(%(ref)s, 9) AND s.expires_at > now())
      ELSE NOT EXISTS (SELECT 1 FROM revoked_token r WHERE r.jti = substr(%(ref)s, 5)) END)"""
