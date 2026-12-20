"""Run one or more scenarios.

Examples (from the repo root)::

    .\\venv\\Scripts\\python.exe -m experiments.run_experiment --config experiments/scenarios/vc_20.yaml
    .\\venv\\Scripts\\python.exe -m experiments.run_experiment --all --seeds 42-51
    .\\venv\\Scripts\\python.exe -m experiments.run_experiment --config experiments/scenarios/wa_20.yaml --mode none
    docker exec spark-driver python -m experiments.run_experiment --config experiments/scenarios/vc_20.yaml --engine spark
"""
from __future__ import annotations

import argparse
import glob
import logging
import os
import sys
import time
from typing import Dict, List

from core.config import load_config

SCENARIO_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "scenarios")


def parse_seeds(text: str) -> List[int]:
    seeds: List[int] = []
    for part in text.split(","):
        part = part.strip()
        if "-" in part:
            lo, hi = part.split("-", 1)
            seeds.extend(range(int(lo), int(hi) + 1))
        elif part:
            seeds.append(int(part))
    return seeds


def build_engine(cfg):
    if cfg.experiment.engine == "sim":
        from engine.sim_engine import SimEngine
        return SimEngine(cfg)
    from engine.spark_engine import SparkEngine  # needs PySpark: run inside the spark-driver container
    return SparkEngine(cfg)


def fmt(value) -> str:
    if value is None:
        return "n/a"
    if isinstance(value, float):
        return f"{value:.4f}"
    return str(value)


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    src = parser.add_mutually_exclusive_group(required=True)
    src.add_argument("--config", action="append", help="scenario YAML (repeatable)")
    src.add_argument("--all", action="store_true", help="every scenario in experiments/scenarios")
    parser.add_argument("--seeds", default=None, help="e.g. 42 or 42-51 or 42,43")
    parser.add_argument("--mode", default=None, help="override defense.mode")
    parser.add_argument("--engine", choices=("sim", "spark"), default=None, help="override experiment.engine")
    parser.add_argument("--repetition", type=int, default=None)
    parser.add_argument("--db", default=None, help="SQLite path (default output/experiments.db)")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")

    paths = args.config or sorted(p for p in glob.glob(os.path.join(SCENARIO_DIR, "*.yaml"))
                                  if not os.path.basename(p).startswith("_"))
    base_cfgs = [load_config(p) for p in paths]  # validate everything before running anything
    seeds = parse_seeds(args.seeds) if args.seeds else [None]

    failures = 0
    for path, base in zip(paths, base_cfgs):
        for seed in seeds:
            overrides: Dict[str, Dict] = {}
            if seed is not None:
                overrides.setdefault("experiment", {})["seed"] = seed
            if args.engine:
                overrides.setdefault("experiment", {})["engine"] = args.engine
            if args.repetition is not None:
                overrides.setdefault("experiment", {})["repetition"] = args.repetition
            if args.mode:
                overrides["defense"] = {"mode": args.mode}
            if args.db:
                overrides["storage"] = {"db_path": args.db}
            cfg = load_config(path, overrides)
            t0 = time.perf_counter()
            try:
                result = build_engine(cfg).run()
            except Exception:
                logging.exception("run %s failed", cfg.run_id)
                failures += 1
                continue
            s = result.summary
            print(f"{cfg.run_id:<52} tampered={s['tasks_tampered']:>4}/{s['tasks_primary']:<5} "
                  f"corrupt_cells={fmt(s['committed_corruption_rate'])} "
                  f"final_ok={s['final_sensors_correct']}/{s['final_sensors_total']} "
                  f"recall={fmt(s['recall'])} lat_avg[{s['timing_kind']}]={s['latency_avg_ms']:.2f}ms "
                  f"wall={time.perf_counter() - t0:.2f}s")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
