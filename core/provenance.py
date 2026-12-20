"""Run provenance: which code produced a result."""
from __future__ import annotations

import os
import subprocess
from datetime import datetime, timezone
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent


def _head_from_files() -> str:
    """HEAD's commit read straight from ``.git`` (for containers without a git binary)."""
    git = REPO_ROOT / ".git"
    head = (git / "HEAD").read_text(encoding="utf-8").strip()
    if not head.startswith("ref: "):
        return head
    ref = head[5:]
    loose = git / ref
    if loose.exists():
        return loose.read_text(encoding="utf-8").strip()
    for line in (git / "packed-refs").read_text(encoding="utf-8").splitlines():
        if line.endswith(" " + ref):
            return line.split(" ", 1)[0]
    raise FileNotFoundError(ref)


def git_commit() -> str:
    """Current commit hash, suffixed with ``+dirty`` if tracked files have uncommitted changes.

    Without a git binary (the cluster image), HEAD is read from ``.git`` and the
    dirty flag comes from ``FYP_GIT_COMMIT``, computed on the host with real git
    by the launcher. That value is used only if its hash equals HEAD. Otherwise
    the result is marked ``+unverified``.
    """
    try:
        sha = subprocess.run(["git", "rev-parse", "HEAD"], cwd=REPO_ROOT, capture_output=True,
                             text=True, check=True).stdout.strip()
        dirty = subprocess.run(["git", "status", "--porcelain", "--untracked-files=no"], cwd=REPO_ROOT,
                               capture_output=True, text=True, check=True).stdout.strip()
        return sha + ("+dirty" if dirty else "")
    except (OSError, subprocess.CalledProcessError):
        pass
    try:
        sha = _head_from_files()
    except OSError:
        return "unknown"
    claimed = os.environ.get("FYP_GIT_COMMIT", "")
    if claimed.split("+", 1)[0] == sha:
        return claimed
    return sha + "+unverified"


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")
