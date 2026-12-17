import os
from pathlib import Path

# Unit tests must not reach a developer's running database.
os.environ["DATABASE_URL"] = "postgresql://app:app@127.0.0.1:1/unreachable"
os.environ["POOL_TIMEOUT_S"] = "0.2"

REPO = Path(__file__).resolve().parents[2]
