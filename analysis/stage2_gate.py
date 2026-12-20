"""Stage 2 gate report: SimEngine vs SparkEngine, read from the results DB only.

    python -m analysis.stage2_gate --pairs vc_20:none vc_20:trust_adaptive_ema ... [--seed 42]

For each (scenario, mode) it prints the parity verdict (``experiments.parity``),
the headline metrics of both engines (``run_summary`` / ``metrics_json``) and
SparkEngine's audit (placement honoured, identity match, planned offsets,
speculative attempts, enforcement actions, timing events). Writes the same as
JSON to ``output/parity/stage2_gate_s{seed}.json``.
"""
from __future__ import annotations

import argparse
import json
import os
import sqlite3
import sys
from typing import Dict, List, Optional

from experiments.parity import compare

METRICS = ("tasks_tampered", "tasks_primary", "recall", "precision", "fpr", "committed_corruption_rate",
           "final_sensors_correct", "batches_to_quarantine", "honest_quarantines", "reexec_fraction",
           "latency_avg_ms", "latency_p95_ms", "timing_kind")


def _summary(conn: sqlite3.Connection, run_id: str) -> Optional[Dict]:
    row = conn.execute("SELECT metrics_json FROM run_summary WHERE run_id=?", (run_id,)).fetchone()
    return json.loads(row[0]) if row else None


def _audit(conn: sqlite3.Connection, run_id: str) -> Dict:
    q = lambda sql: conn.execute(sql, (run_id,)).fetchone()  # noqa: E731
    w = q("SELECT COUNT(*), SUM(placement_honored), SUM(identity_match) FROM spark_tasks "
          "WHERE run_id=? AND winner AND phase != 'warmup'")
    b = q("SELECT COUNT(*), SUM(offsets_ok), AVG(wall_ms) FROM spark_batches WHERE run_id=?")
    spec = q("SELECT COUNT(*), SUM(winner) FROM spark_tasks WHERE run_id=? AND speculative")
    enf = conn.execute("SELECT batch_id, executor_id, action, effective FROM enforcement_events WHERE run_id=?",
                       (run_id,)).fetchall()
    commit = q("SELECT git_commit, status FROM experiments WHERE run_id=?")
    return {"tasks": w[0], "placement_honored": w[1], "identity_match": w[2],
            "batches": b[0], "offsets_ok": b[1], "avg_foreachbatch_wall_ms": b[2],
            "speculative_attempts": spec[0], "speculative_won": spec[1],
            "enforcement": [tuple(r) for r in enf], "git_commit": commit[0] if commit else None,
            "status": commit[1] if commit else None}


def main(argv: Optional[List[str]] = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--db", default=os.environ.get("FYP_DB_PATH", "output/experiments.db"))
    ap.add_argument("--pairs", nargs="+", required=True, help="scenario:mode")
    ap.add_argument("--seed", type=int, default=42)
    args = ap.parse_args(argv)
    conn = sqlite3.connect(args.db)
    out = []
    all_ok = True
    for pair in args.pairs:
        scen, mode = pair.split(":")
        sim = f"{scen}__sim__{mode}__s{args.seed}__r0"
        spk = f"{scen}__spark__{mode}__s{args.seed}__r0"
        ss, sp = _summary(conn, sim), _summary(conn, spk)
        if ss is None or sp is None:
            print(f"{pair}: missing run(s)")
            all_ok = False
            continue
        par = compare(conn, sim, spk)
        audit = _audit(conn, spk)
        all_ok &= par["identical"]
        entry = {"scenario": scen, "mode": mode, "parity_identical": par["identical"],
                 "first_divergent_batch": par["first_divergent_batch"],
                 "parity": {k: v["identical"] for k, v in par["integrity"].items()},
                 "timing_rows": {k: [v["rows_a"], v["rows_b"]] for k, v in par["timing"].items()},
                 "sim": {k: ss.get(k) for k in METRICS}, "spark": {k: sp.get(k) for k in METRICS},
                 "spark_audit": audit}
        out.append(entry)
        f = lambda v: "n/a" if v is None else (f"{v:.3f}" if isinstance(v, float) else str(v))  # noqa: E731
        print(f"{scen:15s} {mode:20s} parity={'IDENTICAL' if par['identical'] else 'DIVERGES@' + str(par['first_divergent_batch'])}"
              f"  tampered {ss['tasks_tampered']}/{sp['tasks_tampered']}  recall {f(ss['recall'])}/{f(sp['recall'])}"
              f"  fpr {f(ss['fpr'])}/{f(sp['fpr'])}  corrupt {f(ss['committed_corruption_rate'])}/{f(sp['committed_corruption_rate'])}"
              f"  final {ss['final_sensors_correct']}/{sp['final_sensors_correct']}"
              f"  b2q {f(ss['batches_to_quarantine'])}/{f(sp['batches_to_quarantine'])}"
              f"  reexec {f(ss['reexec_fraction'])}/{f(sp['reexec_fraction'])}"
              f"  lat avg modeled {f(ss['latency_avg_ms'])} | measured {f(sp['latency_avg_ms'])} p95 {f(sp['latency_p95_ms'])}"
              f"  placed {audit['placement_honored']}/{audit['tasks']} id {audit['identity_match']}/{audit['tasks']}"
              f"  offsets {audit['offsets_ok']}/{audit['batches']}  LATE {par['timing']['late_events']['rows_a']}/"
              f"{par['timing']['late_events']['rows_b']}  spec {audit['speculative_attempts']}"
              f"  enf {audit['enforcement']}")
    path = os.path.join(os.path.dirname(os.path.abspath(args.db)), "parity", f"stage2_gate_s{args.seed}.json")
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8") as fh:
        json.dump(out, fh, indent=2, default=str)
    print("ALL IDENTICAL" if all_ok else "NOT ALL IDENTICAL", "->", path)
    return 0 if all_ok else 1


if __name__ == "__main__":
    sys.exit(main())
