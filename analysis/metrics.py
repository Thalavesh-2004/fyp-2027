"""Run-level metrics, computed **only from the database**.

Every number that reaches a table, plot, dashboard or LaTeX file comes from
``summarize_run`` (or later aggregations of ``run_summary``), never from
in-memory engine state. The DB is the single source of truth.

Detection is scored per primary task (one per (batch, partition)):

* positive label  = oracle says the committed-candidate output was tampered
* predicted flag  = a verification event with an integrity verdict
  (``FAIL``, ``TIE_BROKEN``, ``INVARIANT_FAIL``) for that (batch, partition)

DELAY outputs are correct, so they are not integrity positives. Timeliness
detection is reported separately (Stage 1).
"""
from __future__ import annotations

import json
import math
from typing import Dict, List, Optional, Sequence

from storage.repository import Repository

INTEGRITY_VERDICTS = ("FAIL", "TIE_BROKEN", "INVARIANT_FAIL")


def percentile(values: Sequence[float], q: float) -> float:
    """Linear-interpolated percentile (same rule as numpy's default)."""
    if not values:
        return 0.0
    xs = sorted(values)
    pos = (len(xs) - 1) * q / 100.0
    lo, hi = math.floor(pos), math.ceil(pos)
    if lo == hi:
        return float(xs[lo])
    return float(xs[lo] + (xs[hi] - xs[lo]) * (pos - lo))


def _ratio(num: float, den: float) -> Optional[float]:
    return None if den == 0 else num / den


def summarize_run(repo: Repository, run_id: str) -> Dict:
    exp = repo.query("SELECT * FROM experiments WHERE run_id = ?", (run_id,))
    if not exp:
        raise KeyError(f"run {run_id} not found")
    exp = exp[0]

    tasks = repo.query(
        "SELECT batch_id, partition_id, executor_id, attack_active, tampered, delayed "
        "FROM tasks WHERE run_id = ? AND role = 'primary'", (run_id,))
    flagged_keys = {
        (r["batch_id"], r["partition_id"])
        for r in repo.query(
            f"SELECT batch_id, partition_id FROM verification_events WHERE run_id = ? "
            f"AND verdict IN ({','.join('?' * len(INTEGRITY_VERDICTS))})", (run_id, *INTEGRITY_VERDICTS))
    }
    recovered_keys = {
        (r["batch_id"], r["partition_id"])
        for r in repo.query("SELECT batch_id, partition_id FROM verification_events "
                            "WHERE run_id = ? AND recovered = 1", (run_id,))
    }

    tp = fp = fn = tn = 0
    tampered_recovered = 0
    for t in tasks:
        key = (t["batch_id"], t["partition_id"])
        positive, flagged = bool(t["tampered"]), key in flagged_keys
        if positive and flagged:
            tp += 1
        elif positive:
            fn += 1
        elif flagged:
            fp += 1
        else:
            tn += 1
        if positive and key in recovered_keys:
            tampered_recovered += 1
    n_tampered = tp + fn
    precision = _ratio(tp, tp + fp)
    recall = _ratio(tp, n_tampered)
    f1 = None
    if precision is not None and recall is not None and precision + recall > 0:
        f1 = 2 * precision * recall / (precision + recall)

    cells = repo.query("SELECT correct FROM oracle_eval WHERE run_id = ? AND batch_id >= 0", (run_id,))
    final = repo.query("SELECT correct FROM oracle_eval WHERE run_id = ? AND batch_id = -1", (run_id,))
    batches = repo.query("SELECT latency_ms, n_events, records_reexecuted FROM batches WHERE run_id = ? "
                         "ORDER BY batch_id", (run_id,))
    latencies = [b["latency_ms"] for b in batches]
    total_events = sum(b["n_events"] for b in batches)
    reexec = sum(b["records_reexecuted"] or 0 for b in batches)
    total_time_s = sum(latencies) / 1000.0

    quarantine = repo.query(
        "SELECT MIN(batch_id) AS first FROM scheduler_events WHERE run_id = ? AND action = 'QUARANTINE' "
        "AND executor_id IN (SELECT value FROM json_each(?))", (run_id, exp["byzantine_executors"] or "[]"))
    first_q = quarantine[0]["first"] if quarantine else None

    cells_corrupted = sum(1 for c in cells if not c["correct"])
    summary = {
        "run_id": run_id,
        "timing_kind": exp["timing_kind"],
        "tasks_primary": len(tasks),
        "tasks_attacked": sum(1 for t in tasks if t["attack_active"]),
        "tasks_tampered": n_tampered,
        "tasks_delayed": sum(1 for t in tasks if t["delayed"]),
        "tampered_task_rate": _ratio(n_tampered, len(tasks)),
        "cells_total": len(cells),
        "cells_corrupted": cells_corrupted,
        "committed_corruption_rate": _ratio(cells_corrupted, len(cells)),
        "final_sensors_correct": sum(1 for c in final if c["correct"]),
        "final_sensors_total": len(final),
        "tasks_flagged": tp + fp,
        "true_positives": tp,
        "false_positives": fp,
        "false_negatives": fn,
        "true_negatives": tn,
        "precision": precision,
        "recall": recall,
        "f1": f1,
        "fpr": _ratio(fp, fp + tn),
        "tampered_recovered": tampered_recovered,
        "recovery_rate": _ratio(tampered_recovered, n_tampered),
        "batches_to_quarantine": first_q,
        "records_reexecuted": reexec,
        "reexec_fraction": _ratio(reexec, total_events),
        "latency_avg_ms": sum(latencies) / len(latencies) if latencies else 0.0,
        "latency_p95_ms": percentile(latencies, 95),
        "throughput_eps": _ratio(total_events, total_time_s),
    }
    row = dict(summary)
    row["metrics_json"] = json.dumps(summary, sort_keys=True)
    with repo.connect() as conn:
        conn.execute("DELETE FROM run_summary WHERE run_id = ?", (run_id,))
        repo._insert(conn, "run_summary", [row])
    return summary


def load_summaries(repo: Repository, where: str = "1=1", params: Sequence = ()) -> List[Dict]:
    rows = repo.query(
        f"SELECT e.*, s.metrics_json FROM experiments e JOIN run_summary s USING (run_id) WHERE {where} "
        f"ORDER BY e.experiment_id, e.defense_mode, e.seed, e.repetition", params)
    out = []
    for r in rows:
        d = dict(r)
        d.update(json.loads(d.pop("metrics_json")))
        out.append(d)
    return out
