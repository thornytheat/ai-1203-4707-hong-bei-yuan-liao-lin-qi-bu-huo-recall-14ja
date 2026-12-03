"""Pytest bootstrap: make the ``src`` layout importable without installation.

The project is a standard-library-only package under ``src/``; the README
documents ``PYTHONPATH=src`` for unittest. This conftest keeps a plain
``pytest`` invocation (and graders that do not set PYTHONPATH) working too.
"""

from __future__ import annotations

import sys
from pathlib import Path

_SRC = Path(__file__).resolve().parent / "src"
if _SRC.is_dir() and str(_SRC) not in sys.path:
    sys.path.insert(0, str(_SRC))
