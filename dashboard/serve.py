"""Results dashboard: a tiny HTTP server that reads ``output/experiments.db`` live.

    .\\venv\\Scripts\\python.exe -m dashboard.serve            # http://127.0.0.1:8050
    .\\venv\\Scripts\\python.exe -m dashboard.serve --db other.db --port 8060

Standard library only. Every request opens the DB read-only and computes its
answer from the stored runs, so nothing is cached and nothing is precomputed.
SimEngine (modeled) and SparkEngine (measured) results are returned under
separate keys and are never aggregated together.
"""
from __future__ import annotations

import argparse
import json
import os
import sqlite3
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from analysis.aggregate import MODE_LABEL, MODES, SCENARIOS, connect, group, load_runs  # noqa: E402

INDEX = Path(__file__).with_name("index.html")
DB_PATH = os.environ.get("FYP_DB_PATH", str(ROOT / "output" / "experiments.db"))


def _stat(s):
    return {"mean": s.mean, "half": s.half, "n": s.n}


def api_meta(conn, q):
    rows = conn.execute("SELECT engine, timing_kind, COUNT(*), GROUP_CONCAT(DISTINCT substr(git_commit, 1, 7)), "
                        "MIN(seed), MAX(seed) FROM experiments WHERE status='completed' GROUP BY engine, timing_kind")
    return {"db": DB_PATH, "engines": [{"engine": e, "timing_kind": t, "runs": n, "commits": (c or "").split(","),
                                        "seed_min": lo, "seed_max": hi} for e, t, n, c, lo, hi in rows],
            "modes": [{"id": m, "label": MODE_LABEL[m]} for m in MODES], "scenarios": list(SCENARIOS)}


def api_summary(conn, q):
    engine = q.get("engine", ["sim"])[0]
    runs = load_runs(conn, engine)
    out = []
    for (eng, timing, scen, mode), e in group(runs, ("scenario", "mode")).items():
        out.append({"engine": eng, "timing_kind": timing, "scenario": scen, "mode": mode, "n": e["_n"],
                    "seeds": e["_seeds"], "commits": e["_commits"],
                    "metrics": {k: _stat(v) for k, v in e.items() if not k.startswith("_")}})
    return {"engine": engine, "groups": out}


def api_runs(conn, q):
    sql = ("SELECT run_id, engine, timing_kind, experiment_id AS scenario, defense_mode AS mode, seed, git_commit, "
           "started_at FROM experiments WHERE status='completed'")
    args = []
    for key, col in (("engine", "engine"), ("scenario", "experiment_id"), ("mode", "defense_mode")):
        if key in q:
            sql += f" AND {col} = ?"
            args.append(q[key][0])
    return {"runs": [dict(r) for r in conn.execute(sql + " ORDER BY seed", args)]}


def api_trust(conn, q):
    rid = q["run_id"][0]
    series = {}
    for b, e, t, tier, d in conn.execute("SELECT batch_id, executor_id, trust, tier, timeliness_d FROM trust_history "
                                         "WHERE run_id=? ORDER BY batch_id", (rid,)):
        s = series.setdefault(e, {"batch": [], "trust": [], "tier": [], "d": []})
        s["batch"].append(b)
        s["trust"].append(t)
        s["tier"].append(tier)
        s["d"].append(d)
    events = [dict(r) for r in conn.execute("SELECT batch_id, executor_id, action, reason FROM scheduler_events "
                                            "WHERE run_id=? ORDER BY batch_id", (rid,))]
    byz = conn.execute("SELECT byzantine_executors, timing_kind FROM experiments WHERE run_id=?", (rid,)).fetchone()
    return {"run_id": rid, "series": series, "events": events,
            "byzantine": json.loads(byz[0]) if byz and byz[0] else [], "timing_kind": byz[1] if byz else None}


def api_parity(conn, q):
    from analysis.aggregate import parity_rows
    rows = []
    for r in parity_rows(conn):
        rows.append({"scenario": r["scenario"], "mode": r["mode"], "seed": r["seed"], "identical": r["identical"],
                     "first_divergent_batch": r["first_divergent_batch"],
                     "late_sim": r["late_sim"], "late_spark": r["late_spark"],
                     "corrupt_sim": r["sim"]["committed_corruption_rate"],
                     "corrupt_spark": r["spark"]["committed_corruption_rate"],
                     "reexec_sim": r["sim"]["reexec_fraction"], "reexec_spark": r["spark"]["reexec_fraction"],
                     "latency_measured": r["spark"]["latency_avg_ms"]})
    return {"rows": rows}


ROUTES = {"/api/meta": api_meta, "/api/summary": api_summary, "/api/runs": api_runs, "/api/trust": api_trust,
          "/api/parity": api_parity}


class Handler(BaseHTTPRequestHandler):
    def _send(self, code, body: bytes, ctype: str):
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):  # noqa: N802
        url = urlparse(self.path)
        if url.path in ("/", "/index.html"):
            return self._send(200, INDEX.read_bytes(), "text/html; charset=utf-8")
        fn = ROUTES.get(url.path)
        if fn is None:
            return self._send(404, b"not found", "text/plain")
        try:
            conn = connect(DB_PATH)
            try:
                payload = fn(conn, parse_qs(url.query))
            finally:
                conn.close()
            return self._send(200, json.dumps(payload, default=str).encode("utf-8"), "application/json")
        except Exception as exc:  # report, never crash the server
            return self._send(500, json.dumps({"error": str(exc)}).encode("utf-8"), "application/json")

    def log_message(self, fmt, *args):
        pass


def main(argv=None) -> int:
    global DB_PATH
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--db", default=DB_PATH)
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=8050)
    args = ap.parse_args(argv)
    DB_PATH = os.path.abspath(args.db)
    if not os.path.exists(DB_PATH):
        print(f"no database at {DB_PATH}", file=sys.stderr)
        return 2
    server = ThreadingHTTPServer((args.host, args.port), Handler)
    print(f"dashboard on http://{args.host}:{args.port}  (db: {DB_PATH})")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
