"""Readiness state of the process, shared by /ready and the shutdown code."""

_draining = False


def start_draining() -> None:
    global _draining
    _draining = True


def is_draining() -> bool:
    return _draining
