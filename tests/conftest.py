"""Test isolation: no test may read or write the real ``output/`` results.

Every test gets ``FYP_DB_PATH`` / ``FYP_OUTPUT_DIR`` pointing into its own temp
directory, and the session fails if the real ``output/experiments.db`` was
created or modified while tests ran.
"""
from __future__ import annotations

import os
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

REAL_DB = ROOT / "output" / "experiments.db"


def _fingerprint(path: Path):
    return (path.stat().st_mtime_ns, path.stat().st_size) if path.exists() else None


@pytest.fixture(scope="session", autouse=True)
def _real_db_untouched():
    before = _fingerprint(REAL_DB)
    yield
    after = _fingerprint(REAL_DB)
    assert before == after, f"tests modified the real results database {REAL_DB}"


@pytest.fixture(autouse=True)
def _isolated_outputs(tmp_path, monkeypatch):
    monkeypatch.setenv("FYP_DB_PATH", str(tmp_path / "test.db"))
    monkeypatch.setenv("FYP_OUTPUT_DIR", str(tmp_path / "results"))
    monkeypatch.chdir(tmp_path)  # any stray relative "output/..." path lands in tmp
    yield


@pytest.fixture
def small_workload_dict():
    """A fast workload: 20 batches x 600 events over 6 partitions."""
    return {
        "experiment": {"id": "t", "engine": "sim", "seed": 42},
        "workload": {"total_events": 12_000, "partitions": 6, "events_per_batch": 600},
    }


SCENARIO_DIR = ROOT / "experiments" / "scenarios"
