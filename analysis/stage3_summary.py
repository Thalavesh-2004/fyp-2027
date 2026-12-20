"""Stage 3 summary in Markdown, computed from ``experiments.db`` alone.

    python -m analysis.stage3_summary [--db output/experiments.db] [--out output/stage3_summary.md]

Modeled (SimEngine) and measured (SparkEngine) results are in separate sections.
Cells are mean ± 95% CI (Student t) over seeds.
"""
from __future__ import annotations

import argparse
import os
from typing import Dict, List

from analysis.aggregate import MODE_LABEL, MODES, SCENARIOS, connect, group, load_runs
from core.provenance import utc_now


def c(s, digits=3, pct=False) -> str:
    if s is None or s.mean is None:
        return "–"
    k = 100.0 if pct else 1.0
    if s.half is None:
        return f"{s.mean * k:.{digits}f}"
    return f"{s.mean * k:.{digits}f} ± {s.half * k:.{digits}f}"


def _md(head: List[str], rows: List[List[str]]) -> str:
    out = ["| " + " | ".join(head) + " |", "|" + "|".join("---" for _ in head) + "|"]
    out += ["| " + " | ".join(r) + " |" for r in rows]
    return "\n".join(out) + "\n"


def build(db: str) -> str:
    conn = connect(db)
    sim, spark = load_runs(conn, "sim"), load_runs(conn, "spark")
    parts = [f"# Stage 3 results summary\n\nGenerated {utc_now()} from `{db}` by `analysis/stage3_summary.py`.\n"]

    inv = conn.execute("SELECT engine, timing_kind, git_commit, COUNT(*), COUNT(DISTINCT experiment_id), "
                       "COUNT(DISTINCT defense_mode), MIN(seed), MAX(seed) FROM experiments WHERE status='completed' "
                       "GROUP BY 1, 2, 3 ORDER BY 1, 3").fetchall()
    parts.append("## Run inventory\n\n" + _md(
        ["Engine", "Timing", "Git commit", "Runs", "Scenarios", "Modes", "Seeds"],
        [[e, t, (g or "")[:12], str(n), str(ns), str(nm), f"{lo}–{hi}"] for e, t, g, n, ns, nm, lo, hi in inv]))

    gs = group(sim, ("scenario", "mode"))
    parts.append("## SimEngine (modeled timing): defence modes on VC 20%\n\n" + _md(
        ["Mode", "n", "Corrupt cells (%)", "Recall", "Precision", "Re-exec fraction", "Batches to quarantine",
         "Latency avg (modeled ms)"],
        [[MODE_LABEL[m], str(e["_n"]), c(e["committed_corruption_rate"], 2, True), c(e["recall"]), c(e["precision"]),
          c(e["reexec_fraction"]), c(e["batches_to_quarantine"], 1), c(e["latency_avg_ms"], 1)]
         for m in MODES for e in [gs.get(("sim", "modeled", "vc_20", m))] if e]))

    rows = []
    for sc in SCENARIOS:
        cells = [sc]
        for m in ("none", "static_sampling", "trust_adaptive_ema", "trust_adaptive_beta"):
            e = gs.get(("sim", "modeled", sc, m))
            cells.append(c(e["committed_corruption_rate"], 2, True) if e else "–")
        e = gs.get(("sim", "modeled", sc, "trust_adaptive_ema"))
        cells += [c(e["recall"]) if e else "–", c(e["reexec_fraction"]) if e else "–",
                  c(e["honest_quarantines"], 2) if e else "–"]
        rows.append(cells)
    parts.append("## SimEngine (modeled timing): attack suite\n\nCorrupted committed cells (%) by mode; detection "
                 "and overhead for trust-adaptive EMA.\n\n" + _md(
                     ["Scenario", "None", "Static sampling", "TA-EMA", "TA-Beta", "TA-EMA recall", "TA-EMA re-exec",
                      "TA-EMA honest quarantines"], rows))

    if spark:
        from analysis.aggregate import parity_rows
        par: Dict = {}
        for r in parity_rows(conn):
            v = par.setdefault((r["scenario"], r["mode"]), [0, 0])
            v[0] += int(r["identical"])
            v[1] += 1
        gp = group(spark, ("scenario", "mode"))
        rows = []
        for (_, _, sc, m), e in gp.items():
            p = par.get((sc, m))
            rows.append([sc, MODE_LABEL[m], ",".join(map(str, e["_seeds"])), c(e["committed_corruption_rate"], 2, True),
                         c(e["recall"]), c(e["reexec_fraction"]), c(e["latency_avg_ms"], 1), c(e["latency_p95_ms"], 1),
                         c(e["throughput_eps"], 0), f"{p[0]}/{p[1]}" if p else "–"])
        same = sum(v[0] for v in par.values())
        tot = sum(v[1] for v in par.values())
        parts.append("## SparkEngine (measured timing): Docker cluster, 6 workers x 1 core\n\n" + _md(
            ["Scenario", "Mode", "Seeds", "Corrupt cells (%)", "Recall", "Re-exec fraction", "Latency avg (ms)",
             "p95 (ms)", "Throughput (ev/s)", "Parity identical"], rows)
            + f"\nCross-engine parity: {same}/{tot} SparkEngine runs make every integrity decision and commit every "
              "output exactly as the SimEngine run with the same scenario, mode and seed.\n")
        aud = conn.execute("SELECT SUM(placement_honored), COUNT(*), SUM(identity_match), SUM(winner), "
                           "SUM(CASE WHEN winner = 1 THEN identity_match ELSE 0 END), "
                           "SUM(CASE WHEN winner = 1 THEN placement_honored ELSE 0 END) FROM spark_tasks").fetchone()
        parts.append(f"\nRouting audit over all cluster task attempts: placement honoured {aud[0]}/{aud[1]}, "
                     f"identity match {aud[2]}/{aud[1]}. Attempts whose result was used: identity match "
                     f"{aud[4]}/{aud[3]}, placement honoured {aud[5]}/{aud[3]}. The remaining attempts are "
                     "discarded speculative copies (spark_speculation mode), which report no host.\n")
    return "\n".join(parts)


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--db", default=os.environ.get("FYP_DB_PATH", "output/experiments.db"))
    ap.add_argument("--out", default="output/stage3_summary.md")
    args = ap.parse_args(argv)
    text = build(args.db)
    os.makedirs(os.path.dirname(args.out) or ".", exist_ok=True)
    with open(args.out, "w", encoding="utf-8") as f:
        f.write(text)
    print(args.out)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
