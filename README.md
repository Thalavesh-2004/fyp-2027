# Trust-Aware Adaptive Scheduling with Lightweight Byzantine Detection for Apache Spark Structured Streaming

SSN College of Engineering, CSE Final Year Project (Batch 20, 2026–2027). Phase II rework, branch `phase2-rework`.
The Phase-I prototype is archived at tag `phase1-prototype`. Its numbers are superseded and must not be reused.

## Layout

| Package | Purpose |
|---|---|
| `core/` | validated config, keyed deterministic RNG, fixed-point arithmetic, mergeable per-sensor partials, `Record`/`Slice` |
| `producer/` | deterministic workload (Uniform(15,45) °C, Uniform(30,90) %RH, 5 sensors, seed 42), `EventLog` with Kafka offset semantics, Kafka publisher |
| `attacks/` | executor-scoped Byzantine fault model: VALUE_CORRUPTION, WRONG_AGGREGATION, DROP_COMPUTATION, DELAY; overt and stealthy variants; always, sleeper, on_off and transient schedules; collusion |
| `engine/` | `task_fn` (shared by both engines), `SimEngine` (simulation, modeled timing), `SparkEngine` (Docker Spark 3.5.0 + Kafka, measured timing), sink |
| `ground_truth/` | independent exact-integer oracle (evaluation only) |
| `verification/`, `trust/`, `scheduler/` | Phase-II control plane (Stage 1+) |
| `storage/` | SQLite schema v2 and repository |
| `analysis/` | metrics, statistics (mean ± 95% CI), figures, LaTeX tables and the Stage 3 summary, all computed from the DB only |
| `dashboard/` | live results dashboard (stdlib HTTP server + one HTML page) reading `output/experiments.db` read-only |
| `experiments/` | scenarios (`experiments/scenarios/*.yaml`) and the CLI |

## Commands (Windows, repo root)

```powershell
.\venv\Scripts\python.exe -m pip install -r requirements.txt
.\venv\Scripts\python.exe -m pytest
.\venv\Scripts\python.exe -m experiments.run_experiment --config experiments/scenarios/vc_20.yaml
.\venv\Scripts\python.exe -m experiments.run_experiment --all --seeds 42-51
.\venv\Scripts\python.exe -m experiments.run_experiment --all --seeds 42-51 --mode trust_adaptive_ema

# Spark cluster (Docker Desktop)
docker compose up -d
docker exec spark-driver python -m experiments.run_experiment --config experiments/scenarios/vc_20.yaml --engine spark --mode trust_adaptive_ema --seeds 42-44
.\venv\Scripts\python.exe -m experiments.parity --scenario vc_20 --mode trust_adaptive_ema --seed 42

# Analysis (everything read from output/experiments.db)
.\venv\Scripts\python.exe -m analysis.figures          # output/figures/*.png
.\venv\Scripts\python.exe -m analysis.export_latex     # output/latex/tables/*.tex
.\venv\Scripts\python.exe -m analysis.stage3_summary   # output/stage3_summary.md
.\venv\Scripts\python.exe -m dashboard.serve           # http://127.0.0.1:8050
```

Results go to `output/experiments.db` and `output/experiment_results/<run_id>/` (`config.yaml`, `metrics.json`, `sink.jsonl`).
SimEngine latency is *modeled* (`timing_kind = 'modeled'`). Measured latency comes only from the Spark cluster engine (`timing_kind = 'measured'`). The two are never pooled in a table, figure or dashboard view.
