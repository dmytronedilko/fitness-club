import os
from pathlib import Path

import pytest

# Unit tests must not reach a developer's running database.
os.environ["DATABASE_URL"] = "postgresql://app:app@127.0.0.1:1/unreachable"
os.environ["POOL_TIMEOUT_S"] = "0.2"

REPO = Path(__file__).resolve().parents[2]


@pytest.fixture
def stand():
    """A throw-away club and members on the running stand (DPC stack tests of lab 3)."""
    from test_stack_entries import Stand

    s = Stand()
    yield s
    s.close()
