"""Publication figures, generated only from ``output/experiments.db``.

    python -m analysis.figures [--db output/experiments.db] [--out output/figures]

Every figure carries a footer naming the engine, the timing kind (modeled or
measured), the number of seeds and the git commit(s) of the runs it shows.
Modeled (SimEngine) and measured (SparkEngine) numbers never share an axis.

Colour: the validated categorical palette (fixed slot order, light mode),
always assigned to the same entity. Single-series panels use one hue and no legend.
"""
from __future__ import annotations

import argparse
import os
import sqlite3
from typing import Dict, List, Optional, Sequence, Tuple

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import numpy as np  # noqa: E402

from analysis.aggregate import MODE_LABEL, MODES, connect, group, load_runs, parity_rows  # noqa: E402
from analysis.stats import mean_ci  # noqa: E402

# validated categorical palette (light), fixed order
SLOT = ["#257de0", "#f47230", "#00b894", "#f2a600", "#ee7fac", "#008a17", "#6a4ce2", "#ec4647"]
INK, INK2, GRID, SURFACE = "#191919", "#666666", "#e6e6e6", "#ffffff"
ACCENT = SLOT[0]
MUTED = "#9c9c9c"

plt.rcParams.update({
    "figure.facecolor": SURFACE, "axes.facecolor": SURFACE, "savefig.facecolor": SURFACE,
    "font.family": "DejaVu Sans", "font.size": 9, "axes.titlesize": 10, "axes.titleweight": "bold",
    "axes.labelsize": 9, "axes.labelcolor": INK, "axes.edgecolor": INK2, "axes.linewidth": 0.6,
    "xtick.color": INK2, "ytick.color": INK2, "xtick.labelsize": 8, "ytick.labelsize": 8,
    "axes.grid": True, "grid.color": GRID, "grid.linewidth": 0.6, "axes.axisbelow": True,
    "axes.spines.top": False, "axes.spines.right": False, "legend.frameon": False, "legend.fontsize": 8,
    "lines.linewidth": 1.5, "savefig.dpi": 200,
})


def _footer(fig, text: str) -> None:
    fig.text(0.01, 0.005, text, fontsize=6.5, color=INK2, ha="left", va="bottom")


def _stamp(engine: str, timing: str, runs: Sequence[Dict]) -> str:
    seeds = sorted({r["seed"] for r in runs})
    commits = sorted({(r["git_commit"] or "unknown")[:7] for r in runs})
    seed_txt = f"seeds {seeds[0]}-{seeds[-1]} (n={len(seeds)})" if seeds else "no runs"
    return (f"{'SimEngine' if engine == 'sim' else 'SparkEngine (Docker cluster)'} | timing: {timing} | "
            f"{seed_txt} | git {', '.join(commits)} | mean ± 95% CI (Student t)")


def _save(fig, out_dir: str, name: str) -> str:
    path = os.path.join(out_dir, name)
    fig.savefig(path, bbox_inches="tight", pad_inches=0.15)
    plt.close(fig)
    return path


def _band(rows_by_run: Dict[str, Dict[int, float]]) -> Tuple[np.ndarray, np.ndarray, np.ndarray]:
    batches = sorted({b for series in rows_by_run.values() for b in series})
    mean, lo, hi = [], [], []
    for b in batches:
        st = mean_ci(series.get(b) for series in rows_by_run.values())
        mean.append(st.mean)
        half = st.half or 0.0
        lo.append(st.mean - half)
        hi.append(st.mean + half)
    return np.array(batches), np.array(mean), np.array([lo, hi])


# ---------------------------------------------------------------------------- 1. trust trajectory
def fig_trust_trajectory(conn: sqlite3.Connection, out: str) -> Optional[str]:
    runs = [r for r in load_runs(conn, "sim") if r["scenario"] == "vc_20"
            and r["mode"] in ("trust_adaptive_ema", "trust_adaptive_beta")]
    if not runs:
        return None
    fig, axes = plt.subplots(1, 2, figsize=(9.2, 3.4), sharey=True)
    for ax, mode in zip(axes, ("trust_adaptive_ema", "trust_adaptive_beta")):
        ids = [r["run_id"] for r in runs if r["mode"] == mode]
        att: Dict[str, Dict[int, float]] = {}
        hon: Dict[str, Dict[int, float]] = {}
        for rid in ids:
            rows = conn.execute("SELECT batch_id, executor_id, trust FROM trust_history WHERE run_id=?", (rid,))
            a, h = {}, {}
            for b, e, t in rows:
                if e == "exec-3":
                    a[b] = t
                else:
                    h.setdefault(b, []).append(t)
            att[rid] = a
            hon[rid] = {b: min(v) for b, v in h.items()}  # worst honest executor
        for label, series, color in (("Honest executors (lowest of 5)", hon, MUTED),
                                     ("Byzantine executor exec-3", att, SLOT[7])):
            x, m, band = _band(series)
            ax.fill_between(x, band[0], band[1], color=color, alpha=0.18, linewidth=0)
            ax.plot(x, m, color=color, label=label)
        last = int(x[-1]) if len(x) else 1
        if not ids:
            ax.text(0.5, 0.5, "no runs", transform=ax.transAxes, ha="center", color=INK2)
        for y, name in ((0.8, "HEALTHY"), (0.5, "DEGRADED"), (0.3, "SUSPECT / QUARANTINE")):
            ax.axhline(y, color=INK2, linewidth=0.6, linestyle=(0, (3, 3)))
            ax.text(last, y + 0.012, name, fontsize=6.5, color=INK2, ha="right", va="bottom")
        ax.set_title(MODE_LABEL[mode])
        ax.set_xlabel("Micro-batch")
        ax.set_xlim(0, last)
        ax.set_ylim(-0.02, 1.05)
    axes[0].set_ylabel("Integrity trust $T_e$")
    axes[0].legend(loc="upper left", bbox_to_anchor=(0.03, 0.76), frameon=True, facecolor=SURFACE, edgecolor="none")
    fig.suptitle("Trust trajectory, VALUE_CORRUPTION 20% on exec-3", x=0.01, ha="left", fontsize=11,
                 fontweight="bold")
    _footer(fig, _stamp("sim", "modeled", runs))
    fig.tight_layout(rect=(0, 0.03, 1, 0.95))
    return _save(fig, out, "fig1_trust_trajectory.png")


def fig_trust_schedules(conn: sqlite3.Connection, out: str) -> Optional[str]:
    scen = [("vc_20", "always"), ("vc_20_on_off", "on/off 10/10"), ("vc_20_sleeper", "sleeper (from 100)"),
            ("vc_20_transient", "transient (50-80)")]
    runs = [r for r in load_runs(conn, "sim") if r["mode"] == "trust_adaptive_ema"
            and r["scenario"] in dict(scen)]
    if not runs:
        return None
    fig, axes = plt.subplots(1, 4, figsize=(11, 2.8), sharey=True)
    for ax, (sid, label) in zip(axes, scen):
        series = {}
        for r in (r for r in runs if r["scenario"] == sid):
            series[r["run_id"]] = dict(conn.execute(
                "SELECT batch_id, trust FROM trust_history WHERE run_id=? AND executor_id='exec-3'", (r["run_id"],)))
        x, m, band = _band(series)
        ax.fill_between(x, band[0], band[1], color=SLOT[7], alpha=0.18, linewidth=0)
        ax.plot(x, m, color=SLOT[7])
        ax.axhline(0.3, color=INK2, linewidth=0.6, linestyle=(0, (3, 3)))
        ax.set_title(label)
        ax.set_xlabel("Micro-batch")
        if len(x):
            ax.set_xlim(0, int(x[-1]))
    axes[0].set_ylabel("Trust of exec-3 (EMA)")
    fig.suptitle("Attacker trust under attack schedules (dashed: quarantine threshold 0.3)", x=0.01, ha="left",
                 fontsize=11, fontweight="bold")
    _footer(fig, _stamp("sim", "modeled", runs))
    fig.tight_layout(rect=(0, 0.04, 1, 0.93))
    return _save(fig, out, "fig1b_trust_schedules.png")


# ---------------------------------------------------------------------------- 2. ablation
def _hbar(ax, labels, stats, color, xlabel, pct=False, highlight=()):
    y = np.arange(len(labels))[::-1]
    k = 100.0 if pct else 1.0
    means = [(s.mean or 0.0) * k for s in stats]
    errs = [(s.half or 0.0) * k for s in stats]
    colors = [color if lab in highlight or not highlight else MUTED for lab in labels]
    ax.barh(y, means, height=0.62, color=colors, xerr=errs, error_kw={"elinewidth": 0.8, "ecolor": INK,
                                                                     "capsize": 2})
    ax.set_yticks(y)
    ax.set_yticklabels(labels)
    ax.set_xlabel(xlabel)
    ax.grid(axis="y", visible=False)
    span = max([m + e for m, e in zip(means, errs)] + [1e-9])
    digits = 1 if pct or max(means + [0.0]) >= 5 else 3  # one precision per panel
    for yi, m, e, s in zip(y, means, errs, stats):
        txt = "n/a" if s.mean is None else f"{m:.{digits}f}"
        ax.text(m + e + span * 0.02, yi, txt, va="center", fontsize=7, color=INK)
    ax.set_xlim(0, span * 1.22)


def fig_ablation(conn: sqlite3.Connection, out: str, engine: str, scenario: str = "vc_20") -> Optional[str]:
    timing = "modeled" if engine == "sim" else "measured"
    runs = [r for r in load_runs(conn, engine) if r["scenario"] == scenario]
    if not runs:
        return None
    table = group(runs, ("mode",))
    modes = [m for m in MODES if (engine, timing, m) in table]
    labels = [MODE_LABEL[m] for m in modes]
    hl = (MODE_LABEL["trust_adaptive_ema"], MODE_LABEL["trust_adaptive_beta"])
    fig, axes = plt.subplots(1, 3, figsize=(11.5, 3.3), sharey=True)
    _hbar(axes[0], labels, [table[(engine, timing, m)]["committed_corruption_rate"] for m in modes], ACCENT,
          "Corrupted committed cells (%) - lower is better", pct=True, highlight=hl)
    _hbar(axes[1], labels, [table[(engine, timing, m)]["reexec_fraction"] for m in modes], ACCENT,
          "Re-executed records / input records", highlight=hl)
    _hbar(axes[2], labels, [table[(engine, timing, m)]["latency_avg_ms"] for m in modes], ACCENT,
          f"Mean batch latency, {timing} (ms)", highlight=hl)
    axes[0].set_title("Output integrity")
    axes[1].set_title("Re-execution overhead")
    axes[2].set_title(f"Latency ({timing})")
    title = "Ablation: defence modes" if engine == "sim" else "Ablation on the Spark cluster"
    fig.suptitle(f"{title}, scenario {scenario} (VALUE_CORRUPTION 20% on exec-3)", x=0.01, ha="left",
                 fontsize=11, fontweight="bold")
    _footer(fig, _stamp(engine, timing, runs))
    fig.tight_layout(rect=(0, 0.04, 1, 0.93))
    return _save(fig, out, f"fig2_ablation_{engine}.png")


# ---------------------------------------------------------------------------- 3. PI controller
def fig_pi(conn: sqlite3.Connection, out: str) -> Optional[str]:
    scen = (("baseline", "No attack"), ("vc_20", "VALUE_CORRUPTION 20%"))
    runs = [r for r in load_runs(conn, "sim") if r["mode"] == "trust_adaptive_ema" and r["scenario"] in dict(scen)]
    if not runs:
        return None
    fig, axes = plt.subplots(2, 2, figsize=(9.5, 4.8), sharex=True)
    for col, (sid, label) in enumerate(scen):
        meas, scale = {}, {}
        sp = None
        for r in (r for r in runs if r["scenario"] == sid):
            rows = conn.execute("SELECT batch_id, setpoint, measured, output_scale FROM pi_controller_log "
                                "WHERE run_id=?", (r["run_id"],)).fetchall()
            meas[r["run_id"]] = {b: m for b, _, m, _ in rows}
            scale[r["run_id"]] = {b: u for b, _, _, u in rows}
            sp = rows[0][1] if rows else sp
        for row, (series, ylab, color) in enumerate(((meas, "Sampled re-exec overhead", SLOT[0]),
                                                     (scale, "Budget scale $u$", SLOT[1]))):
            ax = axes[row][col]
            x, m, band = _band(series)
            ax.fill_between(x, band[0], band[1], color=color, alpha=0.18, linewidth=0)
            ax.plot(x, m, color=color)
            if row == 0 and sp is not None:
                ax.axhline(sp, color=INK, linewidth=0.8, linestyle=(0, (4, 3)))
                ax.text(2, sp, f"setpoint {sp:.2f}", fontsize=7, color=INK, va="bottom", ha="left",
                        bbox={"facecolor": SURFACE, "edgecolor": "none", "pad": 0.5})
                last = int(x[-1])
                warm = min(20, (last + 1) // 10)
                rolling = mean_ci(m[warm:])
                if rolling.mean is not None:
                    ax.text(last - 1, ax.get_ylim()[1] * 0.97,
                            f"mean, batches {warm}-{last}: {rolling.mean:.3f}",
                            fontsize=7, color=INK2, va="top", ha="right")
            if row == 1:
                ax.axhline(1.0, color=INK2, linewidth=0.6, linestyle=(0, (3, 3)))
                ax.set_xlabel("Micro-batch")
            if col == 0:
                ax.set_ylabel(ylab)
            if len(x):
                ax.set_xlim(0, int(x[-1]))
        axes[0][col].set_title(label)
    fig.suptitle("PI overhead-budget controller (trust-adaptive EMA): setpoint vs measured discretionary overhead",
                 x=0.01, ha="left", fontsize=11, fontweight="bold")
    _footer(fig, _stamp("sim", "modeled", runs))
    fig.tight_layout(rect=(0, 0.03, 1, 0.94))
    return _save(fig, out, "fig3_pi_controller.png")


# ---------------------------------------------------------------------------- 4. stealth / collusion
def fig_boundary(conn: sqlite3.Connection, out: str) -> Optional[str]:
    scen = [("vc_20", "VC overt"), ("vc_20_stealthy", "VC stealthy"), ("vc_20_collude", "VC collude"),
            ("vc_20_stealthy_collude", "VC stealthy+collude"), ("wa_20", "WA overt"), ("wa_20_stealthy", "WA stealthy")]
    modes = ["invariants_only", "static_sampling", "trust_adaptive_ema", "full_replication"]
    runs = [r for r in load_runs(conn, "sim") if r["scenario"] in dict(scen) and r["mode"] in modes]
    if not runs:
        return None
    table = group(runs, ("scenario", "mode"))
    fig, axes = plt.subplots(1, 2, figsize=(11, 3.6))
    width = 0.2
    x = np.arange(len(scen))
    for ax, metric, ylab, pct in ((axes[0], "recall", "Detection recall", False),
                                  (axes[1], "committed_corruption_rate", "Corrupted committed cells (%)", True)):
        for i, m in enumerate(modes):
            stats = [table.get(("sim", "modeled", s, m), {}).get(metric) for s, _ in scen]
            k = 100.0 if pct else 1.0
            means = [(st.mean or 0.0) * k if st else 0.0 for st in stats]
            errs = [(st.half or 0.0) * k if st else 0.0 for st in stats]
            xs = x + (i - 1.5) * width
            ax.bar(xs, means, width * 0.9, color=SLOT[i], label=MODE_LABEL[m], yerr=errs,
                   error_kw={"elinewidth": 0.7, "ecolor": INK, "capsize": 1.5})
            top = 1.0 if not pct else 100.0
            for xi, st, mval in zip(xs, stats, means):
                if st is None or st.mean is None:
                    ax.text(xi, top * 0.01, "no runs", rotation=90, fontsize=5.5, color=INK2, ha="center",
                            va="bottom")
                elif mval == 0.0:  # a zero is a result: draw it
                    ax.plot([xi - width * 0.42, xi + width * 0.42], [0, 0], color=SLOT[i], linewidth=2.2,
                            solid_capstyle="butt", zorder=4)
        ax.set_xticks(x)
        ax.set_xticklabels([lab for _, lab in scen], rotation=20, ha="right")
        ax.set_ylabel(ylab)
        ax.grid(axis="x", visible=False)
    axes[0].set_ylim(0, 1.08)
    axes[0].set_title("Detection")
    axes[1].set_title("What reaches the sink")
    handles, labels = axes[1].get_legend_handles_labels()
    fig.legend(handles, labels, loc="upper center", ncol=len(labels), bbox_to_anchor=(0.5, 0.905))
    fig.suptitle("Boundary behaviour: stealthy (in-range) and colluding attackers (a coloured baseline = 0)",
                 x=0.01, ha="left",
                 fontsize=11, fontweight="bold")
    _footer(fig, _stamp("sim", "modeled", runs))
    fig.tight_layout(rect=(0, 0.04, 1, 0.86))
    return _save(fig, out, "fig4_stealth_collusion.png")


# ---------------------------------------------------------------------------- 5. parity
def fig_parity(conn: sqlite3.Connection, out: str, rows: Optional[List[Dict]] = None) -> Optional[str]:
    rows = rows if rows is not None else parity_rows(conn)
    if not rows:
        return None
    fig, axes = plt.subplots(1, 3, figsize=(13, 4.0), gridspec_kw={"width_ratios": [1, 1, 1.25]})
    for ax, metric, label, pct in ((axes[0], "committed_corruption_rate", "Corrupted committed cells (%)", True),
                                   (axes[1], "reexec_fraction", "Re-executed fraction", False)):
        k = 100.0 if pct else 1.0
        xs = [r["sim"][metric] * k for r in rows if r["sim"][metric] is not None]
        ys = [r["spark"][metric] * k for r in rows if r["spark"][metric] is not None]
        hi = max(xs + ys + [1e-9]) * 1.08
        ax.plot([0, hi], [0, hi], color=INK2, linewidth=0.8, linestyle=(0, (3, 3)))
        ok = [r for r in rows if r["identical"]]
        bad = [r for r in rows if not r["identical"]]
        ax.scatter([r["sim"][metric] * k for r in ok], [r["spark"][metric] * k for r in ok], s=22, color=SLOT[0],
                   edgecolor=SURFACE, linewidth=0.8, label="decision-identical run pair", zorder=3)
        if bad:
            ax.scatter([r["sim"][metric] * k for r in bad], [r["spark"][metric] * k for r in bad], s=26,
                       color=SLOT[1], marker="D", edgecolor=SURFACE, linewidth=0.8, label="diverging pair", zorder=3)
        ax.set_xlim(0, hi)
        ax.set_ylim(0, hi)
        ax.set_xlabel(f"SimEngine (modeled run)\n{label}")
        ax.set_ylabel(f"SparkEngine (cluster run)\n{label}")
        far: Dict[Tuple[str, str], List[Dict]] = {}
        for r in rows:  # one annotation per configuration, at its largest gap
            a, b = r["sim"][metric], r["spark"][metric]
            if a is not None and b is not None and abs(a - b) * k > hi * 0.03:
                far.setdefault((r["scenario"], r["mode"]), []).append(r)
        for (sc, mo), rs in far.items():
            r = max(rs, key=lambda q: abs(q["sim"][metric] - q["spark"][metric]))
            note = f"{sc} / {MODE_LABEL[mo]} ({len(rs)} run{'s' if len(rs) > 1 else ''})"
            if mo == "spark_speculation":
                note += "\nreal Spark launched extra copies"
            ax.annotate(note, (r["sim"][metric] * k, r["spark"][metric] * k), xytext=(28, 30),
                        textcoords="offset points", fontsize=6.5, color=INK,
                        arrowprops={"arrowstyle": "-", "color": INK2, "linewidth": 0.6})
    axes[0].set_title("Integrity outcome (one dot per run pair)", fontsize=10)
    axes[1].set_title("Re-execution overhead (one dot per run pair)", fontsize=10)
    if any(not r["identical"] for r in rows):  # a legend only when there are two kinds of dot
        axes[0].legend(loc="lower right")
    # latency: modeled and measured are different quantities -> separate dot rows, never one axis
    configs = sorted({(r["scenario"], r["mode"]) for r in rows})
    ax = axes[2]
    measured = [mean_ci(r["spark"]["latency_avg_ms"] for r in rows if (r["scenario"], r["mode"]) == c)
                for c in configs]
    y = np.arange(len(configs))[::-1]
    ax.errorbar([m.mean for m in measured], y, xerr=[m.half or 0 for m in measured], fmt="o", color=SLOT[0],
                markersize=4, elinewidth=0.8, capsize=2)
    ax.set_yticks(y)
    ax.set_yticklabels([f"{s} / {MODE_LABEL[m]}" for s, m in configs], fontsize=6.5)
    ax.set_xlabel("Measured mean batch latency on the cluster (ms)")
    ax.set_title("Measured latency, SparkEngine only", fontsize=10)
    ax.grid(axis="y", visible=False)
    n_ok = sum(r["identical"] for r in rows)
    fig.suptitle(f"Cross-engine parity: {n_ok}/{len(rows)} SparkEngine runs make SimEngine's decisions exactly",
                 x=0.01, ha="left", fontsize=11, fontweight="bold")
    commits = sorted({(r["spark"]["git_commit"] or "")[:7] for r in rows} | {(r["sim"]["git_commit"] or "")[:7]
                                                                               for r in rows})
    seeds = sorted({r["seed"] for r in rows})
    _footer(fig, f"SimEngine (modeled) vs SparkEngine (measured) on identical seeds {seeds} | git {', '.join(commits)}"
                 " | latency shown for the cluster only; modeled latency is not comparable")
    fig.tight_layout(rect=(0, 0.04, 1, 0.92), w_pad=2.5)
    return _save(fig, out, "fig5_parity.png")


def make_all(db: str, out: str) -> List[str]:
    os.makedirs(out, exist_ok=True)
    conn = connect(db)
    made = [fig_trust_trajectory(conn, out), fig_trust_schedules(conn, out), fig_ablation(conn, out, "sim"),
            fig_ablation(conn, out, "spark"), fig_pi(conn, out), fig_boundary(conn, out), fig_parity(conn, out)]
    return [p for p in made if p]


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--db", default=os.environ.get("FYP_DB_PATH", "output/experiments.db"))
    ap.add_argument("--out", default="output/figures")
    args = ap.parse_args(argv)
    for p in make_all(args.db, args.out):
        print(p)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
