import json
import os

import pytest

from core.config import from_dict, load_config
from engine.sim_engine import SimEngine
from experiments.run_experiment import main as cli_main
from storage.repository import Repository
from tests.conftest import SCENARIO_DIR


def _cfg(base, **sections):
    data = json.loads(json.dumps(base))
    for k, v in sections.items():
        data.setdefault(k, {}).update(v)
    return from_dict(data)


def _vc(base, **attack):
    return _cfg(base, attack={"enabled": True, "type": "VALUE_CORRUPTION", "byzantine_executors": ["exec-3"],
                              "intensity": 0.2, **attack})


def test_baseline_is_fully_correct(small_workload_dict):
    res = SimEngine(_cfg(small_workload_dict)).run()
    s = res.summary
    assert s["tasks_primary"] == 20 * 6
    assert s["tasks_tampered"] == 0 and s["cells_corrupted"] == 0
    assert s["final_sensors_correct"] == s["final_sensors_total"] == 5
    assert s["timing_kind"] == "modeled"
    assert (res.output_dir / "metrics.json").exists() and (res.output_dir / "sink.jsonl").exists()


def test_native_mode_commits_corruption_undetected(small_workload_dict):
    cfg = _vc(small_workload_dict)
    res = SimEngine(cfg).run()
    repo = Repository(cfg.storage.resolved_db_path())
    tasks = repo.query("SELECT executor_id, attack_active, tampered FROM tasks WHERE run_id = ?", (cfg.run_id,))
    assert all(t["executor_id"] == "exec-3" for t in tasks if t["tampered"])   # node-local
    assert sum(t["attack_active"] for t in tasks) == 20                        # one partition per batch
    assert res.summary["tasks_tampered"] == 20
    assert res.summary["tasks_flagged"] == 0 and res.summary["recall"] == 0.0  # native Spark sees nothing
    assert res.summary["final_sensors_correct"] == 0


def test_delay_is_not_an_integrity_fault_but_raises_latency(small_workload_dict):
    base = SimEngine(_cfg(small_workload_dict)).run().summary
    cfg = _cfg(small_workload_dict, experiment={"id": "d"},
               attack={"enabled": True, "type": "DELAY", "byzantine_executors": ["exec-3"], "delay_ms": 500})
    s = SimEngine(cfg).run().summary
    assert s["tasks_tampered"] == 0 and s["final_sensors_correct"] == 5
    assert s["tasks_delayed"] == 20
    assert s["latency_avg_ms"] == pytest.approx(base["latency_avg_ms"] + 500.0)


def test_replay_is_bit_identical(small_workload_dict, tmp_path):
    def snapshot(db):
        cfg = _vc(small_workload_dict, intensity=0.3)
        cfg.storage.db_path = str(tmp_path / db)
        cfg.storage.output_dir = str(tmp_path / (db + "_out"))
        SimEngine(cfg).run()
        repo = Repository(cfg.storage.db_path)
        tasks = [tuple(r) for r in repo.query(
            "SELECT batch_id, partition_id, executor_id, output_hash, tampered FROM tasks ORDER BY id")]
        committed = [tuple(r) for r in repo.query(
            "SELECT * FROM committed_outputs ORDER BY batch_id, sensor_id")]
        sink = (tmp_path / (db + "_out") / cfg.run_id / "sink.jsonl").read_bytes()
        return tasks, committed, sink

    assert snapshot("a.db") == snapshot("b.db")


def test_rerun_replaces_rows(small_workload_dict):
    cfg = _vc(small_workload_dict)
    SimEngine(cfg).run()
    SimEngine(cfg).run()
    repo = Repository(cfg.storage.resolved_db_path())
    assert repo.query("SELECT COUNT(*) AS n FROM tasks")[0]["n"] == 120
    assert repo.query("SELECT COUNT(*) AS n FROM experiments")[0]["n"] == 1
    assert repo.query("SELECT status FROM experiments")[0]["status"] == "completed"


def test_unimplemented_defense_modes_are_refused(small_workload_dict):
    with pytest.raises(NotImplementedError):
        SimEngine(_cfg(small_workload_dict, defense={"mode": "trust_adaptive_ema"}))


def test_collusion_doubles_tampered_tasks(small_workload_dict):
    cfg = _cfg(small_workload_dict, attack={"enabled": True, "type": "VALUE_CORRUPTION", "intensity": 0.2,
                                            "byzantine_executors": ["exec-3", "exec-5"],
                                            "coordination": "collude"})
    assert SimEngine(cfg).run().summary["tasks_tampered"] == 40


def test_cli_runs_a_scenario(tmp_path):
    db = tmp_path / "cli.db"
    rc = cli_main(["--config", str(SCENARIO_DIR / "baseline.yaml"), "--db", str(db), "--seeds", "1,2"])
    assert rc == 0
    rows = Repository(str(db)).query("SELECT run_id FROM experiments ORDER BY run_id")
    assert [r["run_id"] for r in rows] == ["baseline__sim__none__s1__r0", "baseline__sim__none__s2__r0"]


def test_full_scale_scenario_is_fast():
    import time
    cfg = load_config(str(SCENARIO_DIR / "vc_20.yaml"))
    t0 = time.perf_counter()
    s = SimEngine(cfg).run().summary
    assert s["tasks_primary"] == 1200
    assert time.perf_counter() - t0 < 10.0
