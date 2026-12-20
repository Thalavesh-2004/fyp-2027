"""Closed-loop tests: every defence mode end to end through SimEngine."""
import json
import time

import pytest

from core.config import DEFENSE_MODES, from_dict, load_config
from engine.sim_engine import SimEngine
from storage.repository import Repository
from tests.conftest import SCENARIO_DIR


def cfg_for(mode, attack=None, total=12_000, **defense):
    data = {"experiment": {"id": "t", "seed": 42}, "workload": {"total_events": total},
            "defense": {"mode": mode, **defense}}
    if attack:
        data["attack"] = {"enabled": True, "byzantine_executors": ["exec-3"], **attack}
    return from_dict(data)


def run(cfg):
    res = SimEngine(cfg).run()
    return res.summary, Repository(cfg.storage.resolved_db_path())


VC = {"type": "VALUE_CORRUPTION", "intensity": 0.2}
VC_STEALTH = {"type": "VALUE_CORRUPTION", "variant": "stealthy", "intensity": 0.2}


@pytest.mark.parametrize("mode", DEFENSE_MODES)
def test_every_mode_runs_and_is_exact_on_honest_input(mode):
    s, repo = run(cfg_for(mode))
    assert s["tasks_tampered"] == 0 and s["cells_corrupted"] == 0
    assert s["false_positives"] == 0 and s["honest_quarantines"] == 0
    assert repo.query("SELECT status FROM experiments")[0]["status"] == "completed"


def test_none_and_speculation_detect_nothing():
    for mode in ("none", "spark_speculation"):
        s, _ = run(cfg_for(mode, VC))
        assert s["tasks_flagged"] == 0 and s["final_sensors_correct"] == 0


def test_invariants_only_catches_overt_but_not_stealthy():
    s, _ = run(cfg_for("invariants_only", VC))
    assert s["recall"] == 1.0 and s["cells_corrupted"] == 0
    s, _ = run(cfg_for("invariants_only", VC_STEALTH))
    assert s["recall"] == 0.0 and s["cells_corrupted"] > 0


def test_full_replication_is_exact_but_expensive():
    s, _ = run(cfg_for("full_replication", VC_STEALTH))
    assert s["recall"] == 1.0 and s["cells_corrupted"] == 0 and s["precision"] == 1.0
    assert s["reexec_fraction"] >= 1.0


@pytest.mark.parametrize("mode", ["trust_adaptive_ema", "trust_adaptive_beta", "driver_verify"])
def test_trust_modes_quarantine_the_attacker_and_stop_corruption(mode):
    cfg = cfg_for(mode, VC_STEALTH, total=600 * 120)
    s, repo = run(cfg)
    assert s["batches_to_quarantine"] is not None and s["honest_quarantines"] == 0
    assert s["false_positives"] == 0
    q = repo.query("SELECT MIN(batch_id) AS b FROM scheduler_events WHERE action='QUARANTINE' "
                   "AND executor_id='exec-3'")[0]["b"]
    later = repo.query("SELECT COUNT(*) AS n FROM tasks WHERE role='primary' AND executor_id='exec-3' "
                       "AND batch_id > ?", (q,))[0]["n"]
    assert later == 0                                  # no primary work after quarantine
    corrupted_after = repo.query("SELECT COUNT(*) AS n FROM oracle_eval WHERE correct=0 AND batch_id > ?",
                                 (q,))[0]["n"]
    assert corrupted_after == 0


def test_recovered_batches_commit_exact_results():
    """Pre-commit property: a batch whose tampered primaries were all caught commits exact values."""
    for mode in ("trust_adaptive_ema", "static_sampling", "full_replication", "invariants_only"):
        cfg = cfg_for(mode, VC, total=600 * 60)
        run(cfg)
        repo = Repository(cfg.storage.resolved_db_path())
        rows = repo.query("""
            SELECT t.batch_id,
                   SUM(CASE WHEN t.tampered = 1 AND COALESCE(v.recovered, 0) = 0 THEN 1 ELSE 0 END) AS residual
            FROM tasks t LEFT JOIN verification_events v
              ON v.run_id = t.run_id AND v.batch_id = t.batch_id AND v.partition_id = t.partition_id
             AND v.verdict != 'LATE'
            WHERE t.run_id = ? AND t.role = 'primary' GROUP BY t.batch_id""", (cfg.run_id,))
        clean = [r["batch_id"] for r in rows if r["residual"] == 0]
        assert clean
        bad = repo.query(f"SELECT COUNT(*) AS n FROM oracle_eval WHERE run_id = ? AND correct = 0 "
                         f"AND batch_id IN ({','.join('?' * len(clean))})", (cfg.run_id, *clean))[0]["n"]
        assert bad == 0, mode


def test_transient_attacker_is_readmitted():
    cfg = cfg_for("trust_adaptive_ema", {**VC_STEALTH, "intensity": 0.5,
                                         "schedule": {"type": "transient", "start": 10, "end": 30}},
                  total=600 * 120)
    _, repo = run(cfg)
    actions = [(r["batch_id"], r["action"]) for r in repo.query(
        "SELECT batch_id, action FROM scheduler_events WHERE executor_id='exec-3' "
        "AND action IN ('QUARANTINE','READMIT') ORDER BY id")]
    assert actions[0][1] == "QUARANTINE" and 10 <= actions[0][0] < 30
    readmits = [b for b, a in actions if a == "READMIT"]
    assert readmits and readmits[0] >= 30


def test_eviction():
    cfg = cfg_for("trust_adaptive_ema", VC, total=600 * 60, evict_after=10)
    _, repo = run(cfg)
    assert repo.query("SELECT COUNT(*) AS n FROM scheduler_events WHERE action='EVICT' "
                      "AND executor_id='exec-3'")[0]["n"] == 1
    last = repo.query("SELECT tier FROM trust_history WHERE executor_id='exec-3' ORDER BY batch_id DESC LIMIT 1")
    assert last[0]["tier"] == "EVICTED"


def test_delay_is_flagged_as_timeliness_not_integrity():
    delay = {"type": "DELAY", "delay_ms": 500, "task_probability": 0.5}
    s_none, _ = run(cfg_for("none", delay, total=600 * 60))
    s_spec, _ = run(cfg_for("spark_speculation", delay, total=600 * 60))
    s_ta, repo = run(cfg_for("trust_adaptive_ema", delay, total=600 * 60))
    assert s_ta["timing_recall"] == 1.0 and s_ta["timing_precision"] == 1.0
    assert s_ta["tasks_flagged"] == 0 and s_ta["honest_quarantines"] == 0        # not an integrity fault
    assert repo.query("SELECT COUNT(*) AS n FROM scheduler_events WHERE reason LIKE 'timeliness%' "
                      "AND action='DEMOTE'")[0]["n"] > 0
    trust = repo.query("SELECT MIN(trust) AS t FROM trust_history WHERE executor_id='exec-3'")[0]["t"]
    assert trust == 1.0                                                        # T_e untouched by delay
    assert s_spec["latency_avg_ms"] < 0.5 * s_none["latency_avg_ms"]
    assert s_ta["latency_avg_ms"] < s_none["latency_avg_ms"]


def test_driver_verify_uses_no_executor_verifiers():
    s, repo = run(cfg_for("driver_verify", VC_STEALTH, total=600 * 60))
    assert repo.query("SELECT COUNT(*) AS n FROM tasks WHERE role='verifier'")[0]["n"] == 0
    assert s["driver_recomputes"] > 0 and s["recall"] > 0


@pytest.mark.parametrize("coordination,expect_fooled", [("collude", True), ("independent", False)])
def test_stealthy_collusion_exposes_the_quorum_boundary(coordination, expect_fooled):
    """3 executors, 2 Byzantine, k=1 (replication r=2): when a colluder verifies a colluder,
    the quorum certifies a tampered output (f >= k). Independent faults never agree, so they
    are always caught."""
    cfg = from_dict({"experiment": {"id": "c", "seed": 42}, "workload": {"total_events": 600 * 20},
                     "cluster": {"executors": ["exec-1", "exec-3", "exec-5"]},
                     "defense": {"mode": "full_replication", "replication": 2},
                     "attack": {"enabled": True, "type": "VALUE_CORRUPTION", "variant": "stealthy",
                                "intensity": 0.2, "byzantine_executors": ["exec-3", "exec-5"],
                                "coordination": coordination}})
    s, repo = run(cfg)
    fooled = repo.query("""
        SELECT COUNT(*) AS n FROM verification_events v JOIN tasks t
          ON t.run_id = v.run_id AND t.batch_id = v.batch_id AND t.partition_id = v.partition_id
         AND t.role = 'primary'
        WHERE v.verdict = 'PASS' AND t.tampered = 1""")[0]["n"]
    assert (fooled > 0) is expect_fooled
    if not expect_fooled:
        assert s["recall"] == 1.0 and s["cells_corrupted"] == 0


def test_every_executor_byzantine_still_commits_exact_results():
    cfg = from_dict({"experiment": {"id": "all", "seed": 42}, "workload": {"total_events": 600 * 20},
                     "defense": {"mode": "trust_adaptive_ema"},
                     "attack": {"enabled": True, "type": "VALUE_CORRUPTION", "intensity": 0.3,
                                "byzantine_executors": [f"exec-{i}" for i in range(1, 7)]}})
    s, _ = run(cfg)
    assert s["cells_corrupted"] == 0          # every overt fault caught by invariants; driver recovers
    assert s["driver_fallbacks"] > 0


def test_single_executor_cluster_falls_back_to_driver():
    cfg = from_dict({"experiment": {"id": "one", "seed": 42}, "workload": {"total_events": 600 * 10},
                     "cluster": {"executors": ["solo"]}, "defense": {"mode": "full_replication"}})
    s, _ = run(cfg)
    assert s["driver_fallbacks"] == s["verifications"] == 60


def test_pi_holds_discretionary_overhead_near_setpoint():
    cfg = load_config(str(SCENARIO_DIR / "baseline.yaml"), {"defense": {"mode": "trust_adaptive_ema"}})
    _, repo = run(cfg)
    rows = repo.query("SELECT measured, output_scale FROM pi_controller_log ORDER BY batch_id")
    assert len(rows) == 200
    tail = [r["measured"] for r in rows[50:]]
    assert sum(tail) / len(tail) == pytest.approx(cfg.defense.pi_setpoint, abs=0.02)
    assert all(cfg.defense.pi_u_min <= r["output_scale"] <= cfg.defense.pi_u_max for r in rows)


def test_adaptive_replay_is_bit_identical(tmp_path):
    def snapshot(name):
        cfg = cfg_for("trust_adaptive_beta", VC_STEALTH, total=600 * 60)
        cfg.storage.db_path = str(tmp_path / f"{name}.db")
        cfg.storage.output_dir = str(tmp_path / name)
        SimEngine(cfg).run()
        repo = Repository(cfg.storage.db_path)
        return [
            [tuple(r) for r in repo.query(q)] for q in (
                "SELECT batch_id, partition_id, role, replica, executor_id, output_hash FROM tasks ORDER BY id",
                "SELECT batch_id, partition_id, trigger, verdict, reason, agreed_hash FROM verification_events "
                "ORDER BY id",
                "SELECT batch_id, executor_id, trust, tier, sampling_p FROM trust_history "
                "ORDER BY batch_id, executor_id",
                "SELECT * FROM pi_controller_log ORDER BY batch_id",
                "SELECT * FROM committed_outputs ORDER BY batch_id, sensor_id")]

    assert snapshot("a") == snapshot("b")


@pytest.mark.parametrize("mode", ["trust_adaptive_ema", "trust_adaptive_beta", "full_replication"])
def test_full_scale_run_under_10_seconds(mode):
    cfg = load_config(str(SCENARIO_DIR / "vc_20_stealthy.yaml"), {"defense": {"mode": mode}})
    t0 = time.perf_counter()
    s = SimEngine(cfg).run().summary
    elapsed = time.perf_counter() - t0
    assert s["tasks_primary"] == 1200
    assert elapsed < 10.0, f"{mode} took {elapsed:.2f}s"


def test_winning_speculative_copy_is_recorded_once(small_workload_dict):
    from core.config import from_dict

    d = {**small_workload_dict, "attack": {"enabled": True, "type": "DELAY", "byzantine_executors": ["exec-3"],
                                           "task_probability": 1.0, "delay_ms": 500},
         "defense": {"mode": "spark_speculation"}}
    eng = SimEngine(from_dict(d))
    eng.run()
    dup = eng.repo.query("SELECT batch_id, partition_id, role, replica, executor_id, COUNT(*) c FROM tasks "
                         "GROUP BY batch_id, partition_id, role, replica, executor_id HAVING c > 1")
    assert not dup
    assert eng.repo.query("SELECT COUNT(*) FROM tasks WHERE role='speculative'")[0][0] > 0
