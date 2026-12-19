import json

import pytest

from analysis.metrics import percentile, summarize_run
from core.events import Record, Slice
from core.partials import SensorPartial
from engine.sink import IdempotentSink
from ground_truth import oracle
from storage.repository import Repository
from verification.canonicalizer import output_hash


# ---------------------------------------------------------------- oracle
def test_oracle_diff_reports_each_field():
    recs = [Record(0, 0, 1, 0, "S001", 20.0, 50.0), Record(0, 1, 2, 0, "S001", 30.0, 60.0)]
    exp = oracle.expected_stats(recs)
    assert exp["S001"]["count"] == 2 and exp["S001"]["t_sum"] == 5000
    good = {"S001": dict(exp["S001"])}
    assert oracle.is_correct(good, exp)
    for field in oracle.STAT_FIELDS:
        bad = {"S001": dict(exp["S001"])}
        bad["S001"][field] += 1
        assert oracle.diff(bad, exp) == [("S001", field)]
    assert oracle.diff({}, exp) == [("S001", "*")]


# ---------------------------------------------------------------- hash
def test_hash_is_stable_and_binds_provenance():
    p = {"S002": SensorPartial.of("S002", 1, 2), "S001": SensorPartial.of("S001", 3, 4)}
    q = {"S001": SensorPartial.of("S001", 3, 4), "S002": SensorPartial.of("S002", 1, 2)}
    s = Slice(1, 100, 200)
    assert output_hash(5, s, p) == output_hash(5, s, q)
    assert output_hash(5, s, p) != output_hash(6, s, p)
    assert output_hash(5, s, p) != output_hash(5, Slice(1, 100, 201), p)
    tampered = dict(p)
    tampered["S001"] = p["S001"].replace(t_sum=4)
    assert output_hash(5, s, p) != output_hash(5, s, tampered)


# ---------------------------------------------------------------- sink
def test_sink_is_idempotent(tmp_path):
    sink = IdempotentSink(tmp_path / "sink.jsonl")
    parts = {"S001": SensorPartial.of("S001", 1, 2)}
    assert len(sink.commit("r", 0, parts, {}, {})) == 1
    assert sink.commit("r", 0, parts, {}, {}) == []          # replayed batch ignored
    assert len(sink.commit("r", 1, parts, {}, {})) == 1
    lines = (tmp_path / "sink.jsonl").read_text().splitlines()
    assert [json.loads(l)["batch_id"] for l in lines] == [0, 1]


# ---------------------------------------------------------------- metrics
def test_percentile_matches_linear_rule():
    assert percentile([], 95) == 0.0
    assert percentile([5.0], 95) == 5.0
    assert percentile([1, 2, 3, 4], 50) == 2.5
    assert percentile(list(range(1, 101)), 95) == pytest.approx(95.05)


def _run_row(run_id):
    return {"run_id": run_id, "experiment_id": "x", "engine": "sim", "defense_mode": "none",
            "seed": 1, "repetition": 0, "config_hash": "h", "config_json": "{}",
            "byzantine_executors": json.dumps(["exec-3"]), "timing_kind": "modeled", "status": "completed"}


def test_confusion_matrix_from_db(tmp_path):
    repo = Repository(str(tmp_path / "m.db"))
    repo.begin_run(_run_row("r1"))
    labels = [(0, 0, 1), (0, 1, 1), (0, 2, 0), (0, 3, 0)]  # (batch, partition, tampered)
    repo.insert("tasks", [{"run_id": "r1", "batch_id": b, "partition_id": p, "role": "primary",
                           "executor_id": "exec-3", "offset_start": 0, "offset_end": 1,
                           "attack_active": t, "tampered": t, "delayed": 0} for b, p, t in labels])
    # flag (0,0) [TP], (0,2) [FP]; recover (0,0)
    repo.insert("verification_events", [
        {"run_id": "r1", "batch_id": 0, "partition_id": 0, "primary_executor": "exec-3", "verdict": "FAIL",
         "recovered": 1},
        {"run_id": "r1", "batch_id": 0, "partition_id": 2, "primary_executor": "exec-3", "verdict": "FAIL",
         "recovered": 1},
        {"run_id": "r1", "batch_id": 0, "partition_id": 3, "primary_executor": "exec-3", "verdict": "PASS",
         "recovered": 0},
    ])
    repo.insert("batches", [{"run_id": "r1", "batch_id": 0, "n_events": 400, "latency_ms": 100.0,
                             "records_reexecuted": 200}])
    repo.insert("scheduler_events", [{"run_id": "r1", "batch_id": 7, "executor_id": "exec-3",
                                      "action": "QUARANTINE"}])
    s = summarize_run(repo, "r1")
    assert (s["true_positives"], s["false_positives"], s["false_negatives"], s["true_negatives"]) == (1, 1, 1, 1)
    assert s["precision"] == 0.5 and s["recall"] == 0.5 and s["f1"] == 0.5 and s["fpr"] == 0.5
    assert s["tampered_recovered"] == 1 and s["recovery_rate"] == 0.5
    assert s["batches_to_quarantine"] == 7
    assert s["reexec_fraction"] == 0.5
    assert s["throughput_eps"] == 4000.0
    assert len(repo.query("SELECT * FROM run_summary WHERE run_id='r1'")) == 1


def test_undefined_ratios_are_none(tmp_path):
    repo = Repository(str(tmp_path / "m.db"))
    repo.begin_run(_run_row("r2"))
    s = summarize_run(repo, "r2")
    assert s["precision"] is None and s["recall"] is None and s["f1"] is None
