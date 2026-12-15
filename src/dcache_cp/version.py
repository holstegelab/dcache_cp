"""Which dcache_cp is running: release version plus git commit.

The commit is found in one of three places, depending on how the tool was installed:

- ``_build_commit.py``, written by setup.py (``pip install .`` or ``git+https://...``);
- ``ARCHIVE_COMMIT`` below, filled in by git in GitHub source archives (export-subst);
- the git checkout itself (editable install, or ``PYTHONPATH=.../src``).
"""

from __future__ import annotations

import functools
import os
import subprocess
from pathlib import Path

from . import __version__

ARCHIVE_COMMIT = "$Format:%h %cs$"


def git_commit(root: Path) -> str | None:
    """``<hash>[-dirty] <date>`` of the dcache_cp checkout at ``root``, or None."""
    # Require root itself to be the checkout: site-packages may sit inside another repository.
    if not (root / ".git").exists():
        return None

    def git(*args: str) -> str:
        return subprocess.run(["git", "-C", str(root), *args], check=True, text=True, timeout=10,
                              stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                              env={**os.environ, "GIT_OPTIONAL_LOCKS": "0"}).stdout.strip()

    try:
        commit, _, date = git("log", "-1", "--format=%h %cs").partition(" ")
        dirty = "-dirty" if git("status", "--porcelain", "--untracked-files=no") else ""
    except (OSError, subprocess.SubprocessError):
        return None
    return f"{commit}{dirty} {date}" if commit else None


@functools.lru_cache(maxsize=None)
def source_commit() -> str | None:
    try:
        from ._build_commit import COMMIT
        return COMMIT
    except ImportError:
        pass
    if not ARCHIVE_COMMIT.startswith("$"):
        return ARCHIVE_COMMIT
    package = Path(__file__).resolve().parent
    return git_commit(package.parents[1]) if package.parent.name == "src" else None


def version_string() -> str:
    """E.g. ``0.1.0 (facfa3a 2026-12-01)``."""
    return f"{__version__} ({source_commit() or 'commit unknown'})"
