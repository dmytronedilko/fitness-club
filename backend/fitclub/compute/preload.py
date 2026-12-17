"""What the forkserver imports once, so that a process of a computation starts in milliseconds.

The processes of a computation get the `__main__` of the service as `__mp_main__`: with `python -m
fitclub.main` that is `fitclub.main`, which is already imported here. runpy mentions it in a
warning for every process; the warning is expected and carries no information.
"""

import warnings

warnings.filterwarnings("ignore", message=".*'fitclub.main' found in sys.modules.*", category=RuntimeWarning)

import fitclub.main  # noqa: E402, F401
from fitclub.compute import forecast  # noqa: E402, F401
