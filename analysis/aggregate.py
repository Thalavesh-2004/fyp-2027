"""Load completed runs from ``experiments.db`` and aggregate them over seeds.

Every number here comes from the DB (``experiments`` + ``run_summary.metrics_json``).
Modeled (SimEngine) and measured (SparkEngine) results are never pooled. Every
grouping key starts with ``(engine, timing_kind)``, and a run whose timing kind
does not match its engine is rejected.
"""
from __future__ import annotations

import json
import sqlite3
from collections import OrderedDict
from typing import Dict, Iterable, List, Optional, Sequence, Tuple

from analysis.stats import Stat, mean_ci

ENGINE_TIMING = {"sim": "modeled", "spark": "measured"}

MODES = ("none", "invariants_only", "spark_speculation", "full_replication", "static_sampling",
         "trust_adaptive_ema", "trust_adaptive_beta", "driver_verify")
MODE_LABEL = {
    "none": "No defence", "invariants_only": "Invariants only", "spark_speculation": "Spark speculation",
    "full_replication": "Full replication", "static_sampling": "Static sampling",
    "trust_adaptive_ema": "Trust-adaptive (EMA)", "trust_adaptive_beta": "Trust-adaptive (Beta)",
    "driver_verify": "Driver verify",
}
SCENARIOS = ("baseline", "vc_05", "vc_10", "vc_20", "vc_30", "vc_50", "vc_20_stealthy", "wa_20", "wa_20_stealthy",
             "drop_20", "delay_20", "vc_20_on_off", "vc_20_sleeper", "vc_20_transient", "vc_20_collude",
             "vc_20_stealthy_collude")

METRICS = ("recall", "precision", "fpr", "f1", "recovery_rate", "committed_corruption_rate", "final_sensors_correct",
           "tasks_tampered", "residual_tampered_committed", "batches_to_quarantine", "batches_to_first_detection",
           "honest_quarantines", "reexec_fraction", "verifications", "driver_recomputes", "latency_avg_ms",
           "latency_p95_ms", "throughput_eps", "timing_recall", "timing_precision")


def connect(db: str) -> sqlite3.Connection:
    conn = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
    conn.row_factory = sqlite3.Row
    return conn


def load_runs(conn: sqlite3.Connection, engine: Optional[str] = None) -> List[Dict]:
    sql = ("SELECT e.run_id, e.experiment_id AS scenario, e.engine, e.timing_kind, e.defense_mode AS mode, e.seed, "
           "e.repetition, e.git_commit, e.attack_type, e.attack_variant, e.coordination, e.schedule_type, "
           "s.metrics_json FROM experiments e JOIN run_summary s ON s.run_id = e.run_id "
           "WHERE e.status = 'completed'")
    params: Tuple = ()
    if engine:
        sql += " AND e.engine = ?"
        params = (engine,)
    runs = []
    for r in conn.execute(sql, params):
        d = dict(r)
        if ENGINE_TIMING.get(d["engine"]) != d["timing_kind"]:
            raise ValueError(f"{d['run_id']}: engine {d['engine']} with timing_kind {d['timing_kind']}")
        d.update(json.loads(d.pop("metrics_json")))
        runs.append(d)
    return runs


def group(runs: Iterable[Dict], keys: Sequence[str] = ("scenario", "mode"),
          metrics: Sequence[str] = METRICS) -> "OrderedDict[Tuple, Dict]":
    """``(engine, timing_kind, *keys) -> {metric: Stat, '_n': runs, '_seeds': [...], '_commits': [...]}``."""
    buckets: Dict[Tuple, List[Dict]] = {}
    for r in runs:
        buckets.setdefault((r["engine"], r["timing_kind"]) + tuple(r[k] for k in keys), []).append(r)
    out: "OrderedDict[Tuple, Dict]" = OrderedDict()
    for k in sorted(buckets, key=_sort_key):
        rs = buckets[k]
        entry: Dict = {m: mean_ci(r.get(m) for r in rs) for m in metrics}
        entry["_n"] = len(rs)
        entry["_seeds"] = sorted(r["seed"] for r in rs)
        entry["_commits"] = sorted({(r["git_commit"] or "unknown")[:7] for r in rs})
        out[k] = entry
    return out


def _sort_key(k: Tuple):
    def rank(v):
        if v in MODES:
            return (0, MODES.index(v), "")
        if v in SCENARIOS:
            return (0, SCENARIOS.index(v), "")
        return (1, 0, str(v))
    return tuple(rank(v) for v in k)


def commits(runs: Iterable[Dict]) -> List[str]:
    return sorted({(r["git_commit"] or "unknown")[:7] for r in runs})


def stat_of(table: Dict[Tuple, Dict], key: Tuple, metric: str) -> Stat:
    entry = table.get(key)
    return entry[metric] if entry else Stat(None, None, 0, None)


def parity_rows(conn: sqlite3.Connection) -> List[Dict]:
    from experiments.parity import compare
    spark = load_runs(conn, "spark")
    sim = {(r["scenario"], r["mode"], r["seed"], r["repetition"]): r for r in load_runs(conn, "sim")}
    rows = []
    raw = sqlite3.connect(conn.execute("PRAGMA database_list").fetchone()[2])
    for s in spark:
        twin = sim.get((s["scenario"], s["mode"], s["seed"], s["repetition"]))
        if twin is None:
            continue
        rep = compare(raw, twin["run_id"], s["run_id"])
        rows.append({"scenario": s["scenario"], "mode": s["mode"], "seed": s["seed"], "identical": rep["identical"],
                     "first_divergent_batch": rep["first_divergent_batch"], "sim": twin, "spark": s,
                     "late_sim": rep["timing"]["late_events"]["rows_a"],
                     "late_spark": rep["timing"]["late_events"]["rows_b"]})
    return rows
