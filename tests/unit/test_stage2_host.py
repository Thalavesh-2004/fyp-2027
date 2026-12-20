"""Stage 2 pieces that run without a cluster: config, wire format, topic digest,
enforcement hook, parity comparator, shared bookkeeping."""
from __future__ import annotations

import sqlite3

import pytest

from core.config import ConfigError, from_dict
from core.events import Slice
from core.partials import SensorPartial
from engine.base_engine import BaseEngine
from engine.sim_engine import SimEngine
from engine.spark_tasks import decode, encode, payload
from engine.task_fn import TaskOutput, TaskSpec, execute_task
from experiments import parity
from producer.event_log import EventLog
from producer.generator import generate_events
from producer.kafka_publisher import content_digest
from scheduler.enforcement import SimRouter


def _cfg(d, **over):
    out = {k: dict(v) for k, v in d.items()}
    for section, values in over.items():
        out.setdefault(section, {}).update(values)
    return from_dict(out)


# ---------------------------------------------------------------- config
def test_spark_hosts_default_to_one_worker_per_executor(small_workload_dict):
    cfg = _cfg(small_workload_dict)
    assert cfg.spark.hosts(cfg.cluster.executors) == {f"exec-{k}": f"spark-worker-{k}" for k in range(1, 7)}


def test_spark_host_map_override_and_validation(small_workload_dict):
    cfg = _cfg(small_workload_dict, spark={"host_map": {"exec-1": "node-a"}})
    assert cfg.spark.hosts(cfg.cluster.executors)["exec-1"] == "node-a"
    with pytest.raises(ConfigError):
        _cfg(small_workload_dict, spark={"host_map": {"exec-9": "x"}})
    with pytest.raises(ConfigError):  # two logical executors on one host would merge identities
        _cfg(small_workload_dict, spark={"host_map": {"exec-1": "spark-worker-2"}})
    with pytest.raises(ConfigError):
        _cfg(small_workload_dict, spark={"no_such_key": 1})


def test_config_hash_ignores_the_other_engines_section(small_workload_dict):
    a = _cfg(small_workload_dict)
    b = _cfg(small_workload_dict, spark={"locality_wait_s": 9.0})
    assert a.config_hash() == b.config_hash()            # sim ignores spark settings
    sa = _cfg(small_workload_dict, experiment={"engine": "spark"})
    sb = _cfg(small_workload_dict, experiment={"engine": "spark"}, sim_timing={"per_record_us": 99.0})
    sc = _cfg(small_workload_dict, experiment={"engine": "spark"}, spark={"locality_wait_s": 9.0})
    assert sa.config_hash() == sb.config_hash()           # spark ignores the sim cost model
    assert sa.config_hash() != sc.config_hash()
    assert a.run_id != sa.run_id


# ---------------------------------------------------------------- wire format
def test_task_output_roundtrips_through_the_wire_format(small_workload_dict):
    cfg = _cfg(small_workload_dict)
    log = EventLog(generate_events(cfg.workload, cfg.seed), cfg.workload.partitions)
    s = Slice(2, 100, 200)
    out = execute_task(TaskSpec(1, s, "verifier", 2), log.read(s), "exec-4")
    out.duration_ms = 12.5
    d = encode(out, "spark-worker-4", 77, 0)
    back = decode(d, "exec-4")
    assert back.partials == out.partials and back.spec == out.spec
    assert (back.input_count, back.processed_count) == (out.input_count, out.processed_count)
    assert d["self_ms"] == 12.5 and d["task_id"] == 77
    assert '"role":"primary"' in payload(3, s, "primary", 0)


def test_content_digest_identifies_the_published_data(small_workload_dict):
    cfg = _cfg(small_workload_dict)
    ev = generate_events(cfg.workload, 42)
    assert content_digest(ev) == content_digest(generate_events(cfg.workload, 42))
    assert content_digest(ev) != content_digest(generate_events(cfg.workload, 43))


# ---------------------------------------------------------------- enforcement hook
class _RecordingEnforcer(SimRouter):
    def __init__(self):
        self.calls = []

    def evict(self, batch_id, executor_ids):
        self.calls.append((batch_id, list(executor_ids)))
        return [{"run_id": "x", "batch_id": batch_id, "executor_id": e, "host": "h", "action": "KILL_EXECUTOR",
                 "spark_executor_ids": "0", "returned": True, "effective": True, "detail": "test"}
                for e in executor_ids]


def test_pipeline_calls_the_enforcer_once_on_evict(small_workload_dict):
    cfg = _cfg(small_workload_dict,
               attack={"enabled": True, "type": "VALUE_CORRUPTION", "byzantine_executors": ["exec-3"],
                       "intensity": 0.2},
               defense={"mode": "trust_adaptive_ema", "evict_after": 3})
    eng = SimEngine(cfg)
    rec = _RecordingEnforcer()
    eng.pipeline.enforcer = rec
    eng.run()
    assert len(rec.calls) == 1 and rec.calls[0][1] == ["exec-3"]
    evict_batch = eng.repo.query("SELECT batch_id FROM scheduler_events WHERE action='EVICT'")[0][0]
    assert rec.calls[0][0] == evict_batch
    rows = eng.repo.query("SELECT executor_id, action FROM enforcement_events")
    assert [tuple(r) for r in rows] == [("exec-3", "KILL_EXECUTOR")]


def test_sim_router_eviction_adds_no_rows():
    assert SimRouter().evict(5, ["exec-1"]) == []


# ---------------------------------------------------------------- shared bookkeeping
def test_discarded_spark_attempt_has_no_oracle_label(small_workload_dict):
    cfg = _cfg(small_workload_dict)
    eng = SimEngine(cfg)
    stub = TaskOutput(spec=TaskSpec(0, Slice(0, 0, 100), "speculative", 1), executor_id="exec-2",
                      partials={}, input_count=100, processed_count=0)
    stub.extra.update(no_output=True, host="spark-worker-2")
    row = BaseEngine._task_row(eng, 0, stub)
    assert row["tampered"] is None and row["output_hash"] is None and row["host"] == "spark-worker-2"


# ---------------------------------------------------------------- parity comparator
def _run(small_workload_dict, exp_id, **over):
    over.setdefault("attack", {"enabled": True, "type": "VALUE_CORRUPTION", "byzantine_executors": ["exec-3"],
                               "intensity": 0.2})
    over.setdefault("defense", {"mode": "trust_adaptive_ema"})
    cfg = _cfg(small_workload_dict, experiment={"id": exp_id}, **over)
    SimEngine(cfg).run()
    return cfg


def test_parity_identical_for_identical_runs(small_workload_dict):
    a = _run(small_workload_dict, "pa")
    b = _run(small_workload_dict, "pb")
    rep = parity.compare(sqlite3.connect(a.storage.resolved_db_path()), a.run_id, b.run_id)
    assert rep["identical"], rep
    assert rep["integrity"]["committed_outputs"]["rows_a"] == 20 * 5


def test_parity_reports_the_first_divergent_batch(small_workload_dict):
    a = _run(small_workload_dict, "pa")
    b = _run(small_workload_dict, "pc", attack={"enabled": True, "type": "VALUE_CORRUPTION",
                                                "byzantine_executors": ["exec-3"], "intensity": 0.2,
                                                "schedule": {"type": "sleeper", "start": 7}})
    rep = parity.compare(sqlite3.connect(a.storage.resolved_db_path()), a.run_id, b.run_id)
    assert not rep["identical"]
    assert rep["first_divergent_batch"] == 0  # the always-on attacker is caught at batch 0, the sleeper is not


def test_parity_cli_exit_codes(small_workload_dict, capsys):
    a = _run(small_workload_dict, "pa")
    b = _run(small_workload_dict, "pb")
    db = a.storage.resolved_db_path()
    assert parity.main(["--db", db, "--sim", a.run_id, "--spark", b.run_id]) == 0
    assert parity.main(["--db", db, "--sim", a.run_id, "--spark", "missing"]) == 2
    assert "IDENTICAL" in capsys.readouterr().out


def test_partials_survive_json(small_workload_dict):
    import json
    p = SensorPartial.of("S001", 2512, 5050)
    d = encode(TaskOutput(TaskSpec(0, Slice(0, 0, 1)), "exec-1", {"S001": p}, 1, 1), "h", 1, 0)
    assert decode(json.loads(json.dumps(d)), "exec-1").partials == {"S001": p}


# ---------------------------------------------------------------- provenance without git
def test_provenance_without_git_binary(tmp_path, monkeypatch):
    from core import provenance

    git = tmp_path / ".git"
    (git / "refs" / "heads").mkdir(parents=True)
    (git / "HEAD").write_text("ref: refs/heads/phase2-rework\n")
    (git / "refs" / "heads" / "phase2-rework").write_text("abc123\n")
    monkeypatch.setattr(provenance, "REPO_ROOT", tmp_path)

    def no_git(*a, **k):
        raise OSError("git not installed")
    monkeypatch.setattr(provenance.subprocess, "run", no_git)
    monkeypatch.delenv("FYP_GIT_COMMIT", raising=False)
    assert provenance.git_commit() == "abc123+unverified"
    monkeypatch.setenv("FYP_GIT_COMMIT", "abc123")
    assert provenance.git_commit() == "abc123"
    monkeypatch.setenv("FYP_GIT_COMMIT", "abc123+dirty")
    assert provenance.git_commit() == "abc123+dirty"
    monkeypatch.setenv("FYP_GIT_COMMIT", "stale999")   # a stale claim is never trusted
    assert provenance.git_commit() == "abc123+unverified"
    (git / "refs" / "heads" / "phase2-rework").unlink()
    (git / "packed-refs").write_text("# pack-refs\nabc123 refs/heads/phase2-rework\n")
    monkeypatch.delenv("FYP_GIT_COMMIT")
    assert provenance.git_commit() == "abc123+unverified"
