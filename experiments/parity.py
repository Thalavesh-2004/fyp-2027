"""Cross-engine parity: does SparkEngine make the same decisions as SimEngine?

Both engines run the same control plane on the same input with the same seed,
so every *integrity* decision must match row for row:

* primary placement (batch, partition) -> executor
* oracle tamper label of every primary output
* verification events (trigger, verdict, reason, k, fallback, recovery, hashes)
* verifier votes (who voted, which hash, eligible, counted)
* trust trajectory (trust value and tier per executor per batch)
* scheduler tier events, PI controller log
* committed outputs per batch and sensor, and the oracle's verdict on them

*Timing-derived* rows cannot match: SimEngine's clock is modeled, Spark's is
measured. They are reported separately and never counted as a parity failure:
LATE events, timeliness DEMOTE/PROMOTE events and the timeliness D_e column.
If timing ever changes an integrity decision (for example D_e changes
placement), the first divergent batch shows it.

Usage::

    python -m experiments.parity --sim RUN_ID --spark RUN_ID [--db output/experiments.db]
    python -m experiments.parity --scenario vc_20 --mode trust_adaptive_ema --seed 42
"""
from __future__ import annotations

import argparse
import json
import os
import sqlite3
import sys
from typing import Dict, List, Optional, Tuple

STAT = ("count", "t_sum", "t_min", "t_max", "t_sumsq", "h_sum", "h_min", "h_max", "h_sumsq")

# category -> (sql, key columns, value columns). ``?`` is the run id.
INTEGRITY = {
    "primary_placement": (
        "SELECT batch_id, partition_id, executor_id FROM tasks WHERE run_id=? AND role='primary'",
        ("batch_id", "partition_id"), ("executor_id",)),
    "primary_tamper_labels": (
        "SELECT batch_id, partition_id, tampered, attack_active FROM tasks WHERE run_id=? AND role='primary'",
        ("batch_id", "partition_id"), ("tampered", "attack_active")),
    "verification_events": (
        "SELECT batch_id, partition_id, primary_executor, trigger, verdict, reason, k_requested, k_obtained, "
        "driver_fallback, recovered, primary_hash, agreed_hash FROM verification_events "
        "WHERE run_id=? AND trigger != 'timing'",
        ("batch_id", "partition_id"),
        ("primary_executor", "trigger", "verdict", "reason", "k_requested", "k_obtained", "driver_fallback",
         "recovered", "primary_hash", "agreed_hash")),
    "verification_votes": (
        "SELECT batch_id, partition_id, verifier_executor, output_hash, eligible, counted "
        "FROM verification_votes WHERE run_id=?",
        ("batch_id", "partition_id", "verifier_executor"), ("output_hash", "eligible", "counted")),
    "trust_history": (
        "SELECT batch_id, executor_id, trust, alpha, beta, tier, sampling_p FROM trust_history WHERE run_id=?",
        ("batch_id", "executor_id"), ("trust", "alpha", "beta", "tier", "sampling_p")),
    "tier_events": (
        "SELECT batch_id, executor_id, action, reason FROM scheduler_events WHERE run_id=? "
        "AND reason NOT LIKE 'timeliness%'",
        ("batch_id", "executor_id", "action"), ("reason",)),
    "pi_controller": (
        "SELECT batch_id, measured, integral, output_scale FROM pi_controller_log WHERE run_id=?",
        ("batch_id",), ("measured", "integral", "output_scale")),
    "committed_outputs": (
        "SELECT batch_id, sensor_id, " + ", ".join(STAT) + ", partitions_verified, partitions_recovered "
        "FROM committed_outputs WHERE run_id=?",
        ("batch_id", "sensor_id"), STAT + ("partitions_verified", "partitions_recovered")),
    "oracle_eval": (
        "SELECT batch_id, sensor_id, correct, bad_fields FROM oracle_eval WHERE run_id=?",
        ("batch_id", "sensor_id"), ("correct", "bad_fields")),
}

TIMING = {
    "late_events": (
        "SELECT batch_id, partition_id, primary_executor FROM verification_events "
        "WHERE run_id=? AND trigger = 'timing'",
        ("batch_id", "partition_id"), ("primary_executor",)),
    "timeliness_events": (
        "SELECT batch_id, executor_id, action FROM scheduler_events WHERE run_id=? AND reason LIKE 'timeliness%'",
        ("batch_id", "executor_id", "action"), ()),
}


def _table(conn: sqlite3.Connection, sql: str, run_id: str, keys, values) -> Dict[Tuple, Tuple]:
    out: Dict[Tuple, Tuple] = {}
    for r in conn.execute(sql, (run_id,)):
        d = dict(r)
        k = tuple(d[c] for c in keys)
        v = tuple(round(d[c], 9) if isinstance(d[c], float) else d[c] for c in values)
        out.setdefault(k, v)
    return out


def compare(conn: sqlite3.Connection, run_a: str, run_b: str) -> Dict:
    conn.row_factory = sqlite3.Row
    report: Dict = {"run_a": run_a, "run_b": run_b, "integrity": {}, "timing": {}}
    first_div: Optional[int] = None
    for group, spec in (("integrity", INTEGRITY), ("timing", TIMING)):
        for name, (sql, keys, values) in spec.items():
            a, b = _table(conn, sql, run_a, keys, values), _table(conn, sql, run_b, keys, values)
            only_a = sorted(set(a) - set(b))
            only_b = sorted(set(b) - set(a))
            diff = sorted(k for k in set(a) & set(b) if a[k] != b[k])
            bad = only_a + only_b + diff
            entry = {"rows_a": len(a), "rows_b": len(b), "only_a": len(only_a), "only_b": len(only_b),
                     "differ": len(diff), "identical": not bad,
                     "examples": [{"key": list(k), "a": a.get(k), "b": b.get(k)} for k in sorted(bad)[:3]]}
            if bad and group == "integrity":
                batches = [k[0] for k in bad if isinstance(k[0], int) and k[0] >= 0]
                if batches:
                    entry["first_batch"] = min(batches)
                    first_div = min(batches) if first_div is None else min(first_div, min(batches))
            report[group][name] = entry
    report["identical"] = all(v["identical"] for v in report["integrity"].values())
    report["first_divergent_batch"] = first_div
    return report


def main(argv: Optional[List[str]] = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--db", default=os.environ.get("FYP_DB_PATH", "output/experiments.db"))
    ap.add_argument("--sim")
    ap.add_argument("--spark")
    ap.add_argument("--scenario")
    ap.add_argument("--mode")
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--repetition", type=int, default=0)
    ap.add_argument("--out", default=None, help="write the JSON report here")
    args = ap.parse_args(argv)
    if args.scenario:
        base = f"{args.scenario}__{{}}__{args.mode}__s{args.seed}__r{args.repetition}"
        run_a, run_b = base.format("sim"), base.format("spark")
    else:
        run_a, run_b = args.sim, args.spark
    if not (run_a and run_b):
        ap.error("give --sim and --spark, or --scenario and --mode")
    conn = sqlite3.connect(args.db)
    for rid in (run_a, run_b):
        row = conn.execute("SELECT status FROM experiments WHERE run_id=?", (rid,)).fetchone()
        if not row or row[0] != "completed":
            print(f"run {rid} is missing or not completed", file=sys.stderr)
            return 2
    report = compare(conn, run_a, run_b)
    text = json.dumps(report, indent=2, default=str)
    if args.out:
        os.makedirs(os.path.dirname(args.out) or ".", exist_ok=True)
        with open(args.out, "w", encoding="utf-8") as f:
            f.write(text)
    summary = {k: ("ok" if v["identical"] else f"{v['only_a']}/{v['only_b']}/{v['differ']}")
               for k, v in report["integrity"].items()}
    timing = {k: f"{v['rows_a']} vs {v['rows_b']}" for k, v in report["timing"].items()}
    print(f"{run_a}  vs  {run_b}")
    print("  integrity:", summary)
    print("  timing (informational):", timing)
    print("  IDENTICAL" if report["identical"] else f"  DIVERGES from batch {report['first_divergent_batch']}")
    return 0 if report["identical"] else 1


if __name__ == "__main__":
    sys.exit(main())
