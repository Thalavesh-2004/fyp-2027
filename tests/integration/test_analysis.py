"""Stage 3 analysis: statistics, aggregation, LaTeX export, figures and dashboard API on a temp DB."""
import math
import sqlite3

import pytest

from analysis import aggregate, export_latex
from analysis.stats import mean_ci, t975
from core.config import from_dict
from engine.sim_engine import SimEngine

VC = {"enabled": True, "byzantine_executors": ["exec-3"], "type": "VALUE_CORRUPTION", "intensity": 0.2}


def test_t_table_and_ci():
    assert t975(1) == 12.706 and t975(9) == 2.262
    assert abs(t975(200) - 1.972) < 0.01
    s = mean_ci([1.0, 2.0, 3.0, 4.0])
    sd = math.sqrt(sum((x - 2.5) ** 2 for x in (1, 2, 3, 4)) / 3)
    assert s.mean == 2.5 and s.n == 4
    assert abs(s.half - 3.182 * sd / 2) < 1e-12
    one = mean_ci([0.7, None])
    assert one.n == 1 and one.half is None
    assert mean_ci([]).mean is None


@pytest.fixture
def db(tmp_path):
    path = str(tmp_path / "a.db")
    for mode in ("none", "trust_adaptive_ema"):
        for seed in (42, 43):
            cfg = from_dict({"experiment": {"id": "vc_20", "seed": seed}, "workload": {"total_events": 12_000},
                             "defense": {"mode": mode}, "attack": VC, "storage": {"db_path": path}})
            SimEngine(cfg).run()
    return path


def test_aggregate_groups_over_seeds_and_keeps_engines_apart(db):
    conn = aggregate.connect(db)
    runs = aggregate.load_runs(conn, "sim")
    assert len(runs) == 4 and {r["timing_kind"] for r in runs} == {"modeled"}
    g = aggregate.group(runs, ("scenario", "mode"))
    entry = g[("sim", "modeled", "vc_20", "trust_adaptive_ema")]
    assert entry["_n"] == 2 and entry["_seeds"] == [42, 43]
    vals = [r["committed_corruption_rate"] for r in runs if r["mode"] == "trust_adaptive_ema"]
    assert entry["committed_corruption_rate"].mean == pytest.approx(sum(vals) / 2)
    assert aggregate.load_runs(conn, "spark") == []
    conn.close()
    raw = sqlite3.connect(db)
    raw.execute("UPDATE experiments SET timing_kind='measured' WHERE seed=42 AND defense_mode='none'")
    raw.commit()
    raw.close()
    with pytest.raises(ValueError):
        aggregate.load_runs(aggregate.connect(db), "sim")


def test_latex_export_reads_the_db(db, tmp_path):
    out = str(tmp_path / "tables")
    written = export_latex.make_all(db, out)
    names = {p.replace("\\", "/").rsplit("/", 1)[-1] for p in written}
    assert "tab_ablation_sim.tex" in names
    assert "tab_ablation_spark.tex" not in names  # no measured runs -> no measured table
    text = open([p for p in written if p.endswith("tab_ablation_sim.tex")][0], encoding="utf-8").read()
    assert "\\pm" in text and "modeled" in text and "\\begin{table}" in text


def test_figures(db, tmp_path):
    figures = pytest.importorskip("analysis.figures")  # matplotlib lives on the host only
    written = figures.make_all(db, str(tmp_path / "fig"))
    assert any(p.endswith("fig1_trust_trajectory.png") for p in written)
    assert not any(p.endswith("fig2_ablation_spark.png") for p in written)


def test_dashboard_api(db):
    from dashboard import serve
    conn = aggregate.connect(db)
    summary = serve.api_summary(conn, {"engine": ["sim"]})
    assert {g["timing_kind"] for g in summary["groups"]} == {"modeled"}
    runs = serve.api_runs(conn, {"engine": ["sim"], "mode": ["trust_adaptive_ema"]})["runs"]
    trust = serve.api_trust(conn, {"run_id": [runs[0]["run_id"]]})
    assert trust["byzantine"] == ["exec-3"] and len(trust["series"]["exec-3"]["trust"]) == 20
    assert serve.api_parity(conn, {})["rows"] == []


def test_stage3_summary_separates_engines(db):
    from analysis.stage3_summary import build
    text = build(db)
    assert "## Run inventory" in text and "| sim | modeled |" in text
    assert "SimEngine (modeled timing): defence modes on VC 20%" in text
    assert "measured" not in text  # no cluster runs in this DB -> no measured section


def test_latex_numbers_macros(db):
    from analysis.latex_numbers import build
    text = build(db)
    assert "\\providecommand{\\res}[4]" in text
    assert "res@sim@vc_20@trust_adaptive_ema@committed_corruption_rate@ci" in text
    assert "stat@simRuns\\endcsname{4}" in text
    assert "res@spark@" not in text  # no cluster runs -> no measured macros
