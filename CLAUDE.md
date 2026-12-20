# CLAUDE.md — Master Project Knowledge for Claude Code

> **READ THIS FIRST.** This repository (`e:\FYP\fyp-2027`) is the codebase for an SSN College of Engineering CSE Final Year Research Project (Batch 20, Academic Year 2026–2027).  
> **Phase I (September–November 2026)** is complete. **We are now in Phase II.**  
> Note: `docs/phase1/phase1_spec.md` is the *archived Phase-I specification* that restricted Phase I to baseline + attack injection only. Do **not** obey Phase-I exclusions anymore; follow this `CLAUDE.md` and the Phase-II docs below.

---

## 1. Project Identity
- **Official Title:** *Trust-Aware Adaptive Scheduling with Lightweight Byzantine Detection for Apache Spark Structured Streaming*
- **Team (Batch 20):** Saravanan E (`3122235001116`), Udaythalavesh S (`3122235001151`), Saransarvesh K G (`3122235001115`)
- **Guide:** Dr. Y. V. Lokeswari, Associate Professor, Dept. of CSE, SSN College of Engineering
- **Related Artifacts Directory:** `e:\FYP\PPT&REPORTS\`
  - Phase-I Final Report: `e:\FYP\PPT&REPORTS\Phase-1\Phase1_Final_Report.pdf`
  - Phase-2 Review I LaTeX Templates: `e:\FYP\PPT&REPORTS\Phase-2\Review-1-LaTeX-Template\`

## 2. Deep Knowledge Files (Read When Needed)
- `@docs/research/literature_survey.md` — Exhaustive literature survey (CFT vs. BFT, Guardian, LAPUTA, SafeSpark, PVDM, SparkLedger, V-MR, BFT MapReduce, SmartStream, Warden, BIL-Spark, Prosecutor, OsirisBFT, PGVal, ShuffleBench, FL defenses, Spark internals).
- `@docs/research/architecture_strategy.md` — Honest architectural audit, the **Top 5 Viva/Examiner Fixes**, Spark JVM scheduling constraints, pre-commit validation upgrade, threat model boundaries, and required baselines.
- `@docs/research/phase2_workflow.md` — Step-by-step Phase-II execution plan (Stage 0 Audit -> Implementation -> Benchmarking -> LaTeX Review I Report & PPT).
- `@docs/phase1/phase1_reports_summary.md` — Digest of all Phase-1 reports/PPTs + exact Phase-2 Review I LaTeX template structure.
- `@docs/phase1/` — Archived Phase-I specification, baseline architecture, threat model, and September review docs.

---

## 3. Core Problem & Technical Position
1. **Why Spark Fails Under Byzantine Workers:** Apache Spark's fault tolerance relies on RDD lineage recomputation, Write-Ahead Logs (WAL), and checkpointing — all built for **Crash Fault Tolerance (CFT)**. Spark assumes any executor exiting cleanly (`TASK SUCCESS`) returned mathematically correct output. Non-crashing Byzantine workers (bit-flips, container tampering, software bugs, dropped rows, fabricated aggregates, deliberate stalls) silently poison streaming sinks without triggering Spark recovery.
2. **Why Classical BFT / Enclaves / ML Filters Don't Fit Directly:**
   - **PBFT / BFT-SMR:** $3f+1$ replicas and $O(n^2)$ messaging destroy sub-second streaming SLAs.
   - **Hardware Enclaves (LAPUTA / SafeSpark):** Require AMD SEV-SNP or Intel SGX hardware.
   - **Crypto Proofs (zk-SNARKs / Verifiable Computing):** Up to $10\times$ compute overhead.
   - **FL Defenses (Krum / Trimmed Mean / FedSECA):** Work on ML gradient vectors, not relational SQL/windowed aggregates.
3. **Our Niche:** A **software-only, non-invasive, lightweight Byzantine integrity & trust-aware adaptive layer** for Spark Structured Streaming that avoids full replication via probabilistic sampling ($p_e$), canonical SHA-256 verification against independent verifiers, asymmetric EMA / Beta-Bernoulli trust scoring, pre-commit blocking/recovery of corrupted batches, and trust-aware scheduling/quarantine.

---

## 4. Current Codebase Reality (`e:\FYP\fyp-2027`)
- **Completed in Phase I (Clean Rework Authorized in Phase II):**
  - `producer/`: Synthetic IoT generator (`10,000` JSON events, 5 sensors `S001`–`S005`, `temperature` `Uniform(15.0, 45.0)` & `humidity` `Uniform(30.0, 90.0)`, deterministic `seed=42`).
  - `attacks/`: Legacy `DELAY` (`batch_id` missing -> slept once per run), `WRONG_AGGREGATION` (applied per-record too), and un-scoped `target_workers: []` must be cleanly reworked with executor-scoping, deterministic `(seed, batch, partition, offset)` RNG, stealthy variants, and schedules (`always`, `on_off`, `sleeper`, `transient`, `collude`).
  - `streaming/`: Legacy Phase-I code used an in-process single-threaded Python simulation (`run_batch_simulation`, 5 batches) and stale `experiments.db` rows. **Full clean rework is authorized:** do not preserve legacy simulation shortcuts; build genuine dual-engine architecture (`SimEngine` with $N$ logical executors for large sweeps + real Dockerized `SparkEngine` on Spark 3.5.0 + Kafka + Python 3.10).
  - `docker-compose.yml`: Build from `docker/spark/Dockerfile` (Python 3.10, Spark 3.5.0, Kafka connector jar) and add `spark-driver` container so driver and workers share Python 3.10 and mount the repo.
- **Stage 0 Audit Note on Legacy Numbers:** `output/experiments.db` and `Phase1_Final_Report.pdf` disagreed and included the `DELAY` bug. **Do NOT reuse legacy Phase-I numbers** — cleanly re-run all baselines and attack suites on the reworked architecture.
- **Approved Phase-II Architecture Decisions (D1–D11):**
  - Fixed-point centi-degree mergeable partials (`count`, `sum`, `min`, `max`, `sumsq`) per `(batch, partition, sensor)` + Kafka offset provenance (`D1`, `D2`).
  - Pre-commit verification inside `foreachBatch`, separate integrity trust $T_e$ and timeliness drift $D_e$, asymmetric EMA & forgetting-factor Beta-Bernoulli ($\lambda \approx 0.95$) (`D6`–`D8`).
  - Discrete PI overhead-budget controller + static priority score $S_e$ (`D9`).
  - Baselines: `none`, `invariants_only`, `spark_speculation`, `full_replication`, `static_sampling`, `trust_adaptive_ema`, `trust_adaptive_beta` (`D10`).
- **Rework progress (branch `phase2-rework`; legacy prototype tagged `phase1-prototype`):**
  - **Stage 0.5 done:** `core/` (validated config, keyed SHA-256 RNG `drng`, fixed-point, mergeable `SensorPartial`, `Record`/`Slice`), `producer/` (Uniform generator, 120k events / 200 batches x 600 over 6 partitions, round-robin partition layout, `EventLog` with Kafka offset semantics, real Kafka publisher), `attacks/` (executor-scoped model + schedules + `coordination: collude`; DELAY once per attacked task; WA aggregate-only; stealthy in-range variants), `engine/` (`task_fn` shared by both engines, `SimEngine` mode `none` only, idempotent sink), `ground_truth/oracle.py` (independent, exact-integer), `storage/` (fresh v2 schema incl. Stage 1-3 tables), `analysis/metrics.py` (all summaries computed from the DB), scenarios in `experiments/scenarios/`.
  - **Stage 1 done (commit `5c7a56e`):** control plane shared by both engines: `verification/` (`modes.py` mode table, `invariants.py`, `detector.py` (sampling, robust-z latency drift, timeliness D_e), `verifier.py` (quorum + driver tie-break/fallback, `driver_only`), `precommit.py` (`DefensePipeline`, the closed loop per batch)), `trust/trust_registry.py` (asymmetric EMA; Beta with forgetting λ), `scheduler/` (`policy.py` tiers + hysteresis + canary readmission + optional EVICT, `pi_budget.py` PI on *discretionary* sampled overhead with integrator clamping, `adaptive_scheduler.py` S_e placement + verifier selection, `enforcement.py`), `engine/backend.py` (backend protocol) + `engine/sim_backend.py` (modeled clock, modeled speculation). All 8 defence modes run in SimEngine; `none` reproduces the committed re-baseline bit for bit.
  - **Stage 2 done:** cluster image `docker/spark/Dockerfile` (Python 3.10 + Spark 3.5.0 + Kafka jars, no apt), `docker-compose.yml` (6 workers x 1 core, worker identity = hostname `spark-worker-k` <-> `exec-k`, `spark-driver` container with the repo mounted). `engine/spark_engine.py` (Structured Streaming `foreachBatch`; planned offsets read from the batch plan and checked against `batch_slices`), `engine/spark_backend.py` (each phase = one Spark job routed by RDD preferred locations; results bound to executors via REST `taskList`; driver-observed durations), `engine/kafka_io.py`, `scheduler/enforcement.py` `SparkEnforcer` (EVICT = `killExecutor` without restoring capacity; operator readmit = `requestTotalExecutors(N)`), `engine/base_engine.py` (bookkeeping shared by both engines), audit tables `spark_tasks` / `spark_batches` / `enforcement_events`, `experiments/parity.py` (SimEngine vs SparkEngine, decision for decision). `latency_min_excess_ms` raised to 150 ms from measured clean-cluster noise (max 70 ms); SimEngine output unchanged. Cluster tests: `docker exec -e FYP_CLUSTER=1 spark-driver python -m pytest tests/cluster -m cluster`.
  - **Stage 3 done:** experiment matrix at commit `7ae66dc`: SimEngine 16 scenarios x 8 modes x seeds 42-51 (1,280 runs, `modeled`); SparkEngine on the cluster, seeds 42-44 (57 runs, `measured`; the 24 vc_20 runs were re-done in shuffled (mode, seed) order at `9822cb2`, same engine code): vc_20 x 8 modes, trust_adaptive_ema on baseline / vc_20_stealthy / vc_20_stealthy_collude / vc_20_collude / wa_20 / wa_20_stealthy / drop_20 / delay_20 / vc_20_on_off / vc_20_transient, and delay_20 x spark_speculation. Parity 54/57 (2 delay_20 x spark_speculation runs: real Spark launched extra speculative copies; 1 drop_20 run: Spark delay scheduling placed one primary off its preferred executor onto the quarantined attacker, which verification caught, committed output identical). `analysis/stats.py` (mean ± 95% CI, Student t), `analysis/aggregate.py` (load/group runs keyed by `(engine, timing_kind)`; `parity_rows`), `analysis/figures.py` (7 PNGs stamped with engine, timing, seeds, git), `analysis/export_latex.py` (7 booktabs tables for Stage 4), `analysis/stage3_summary.py`, `dashboard/serve.py` + `dashboard/index.html` (live, read-only). Outputs (`output/figures`, `output/latex/tables`, `output/stage3_summary.md`) are git-ignored and regenerated from the DB. Commands: `python -m analysis.figures`, `python -m analysis.export_latex`, `python -m analysis.stage3_summary`, `python -m dashboard.serve` (http://127.0.0.1:8050). Measured cluster latency includes a fixed PySpark per-task cost (~80-130 ms); with an attacker quarantined, 6 partitions run on 5 single-core executors (two primaries on one executor per batch) and verification is a separate Spark job, which is why trust-adaptive modes are slower than `none` on the cluster but not in the modeled clock. `analysis/latex_numbers.py` writes every number quoted in the Review I prose as LaTeX macros (`\res{engine}{scenario}{mode}{metric}`, `\stat{name}`); the report and slides live in `PPT&REPORTS/Phase-2/Review-1-LaTeX-Template/` and build with `bash make_review.sh` (texlive in Docker).
  - SimEngine latency is **modeled** (virtual clock, `timing_kind='modeled'`); measured latency comes only from SparkEngine. Never mix them.
  - Removed legacy: `streaming/`, `execution/`, `database/`, old `config/`, old dashboard/plots, `Makefile`, `scripts/`.
- **Remaining in Phase II** (Modules 3-5 and the live PySpark + Kafka cluster runner are built: Stages 1-2):
  - Phase-II Review I LaTeX report and presentation (Stage 4), built from `output/latex/tables` and `output/figures`.

---

## 5. Non-Negotiable Rules for Claude Code
1. **Understand, Review & Discuss Before Coding:** First read the codebase + `@docs/phase1/phase1_reports_summary.md` + `@docs/research/architecture_strategy.md` + `@e:\FYP\PPT&REPORTS\Phase-2\Review-1-LaTeX-Template\`. Present a clear architectural analysis, improvements, and full implementation plan to the user for review & discussion **before** editing code.
2. **Exact Phase-2 Templates:** Generate the Phase-2 Review I PPT and Report strictly using the exact LaTeX templates in `e:\FYP\PPT&REPORTS\Phase-2\Review-1-LaTeX-Template\` (`P2R1_Presentation_Template.tex`, `p2r1_reviewreport.tex`, `ssnreview.cls`, `ssn-logo.png`) without changing class/layout styling.
3. **Never Misrepresent PySpark vs. Spark JVM Scheduling:** PySpark cannot silently replace Spark's JVM `TaskSchedulerImpl` / `CoarseGrainedSchedulerBackend`. Always distinguish clearly between:
   - Application/micro-batch partition dispatch & worker-pool scheduling (or `RDD.preferredLocations` / `spark.excludeOnFailure`), vs.
   - Modifying Spark JVM internals (which would require a Scala/Java plugin).
4. **Never Fabricate Benchmark Numbers:** Every metric, table, plot, or dashboard value MUST come from executed experiments stored in `output/experiments.db` or `output/experiment_results/*/metrics.json`.
5. **Windows Environment & Commands:**
   - Python: `.\venv\Scripts\python.exe`
   - Tests: `.\venv\Scripts\python.exe -m pytest` (tests are isolated to temp DBs; they must never touch `output/experiments.db`)
   - Docker Cluster: `docker compose up -d` / `docker compose down`
   - Run a scenario: `.\venv\Scripts\python.exe -m experiments.run_experiment --config experiments/scenarios/vc_20.yaml`
   - Run every scenario over seeds: `.\venv\Scripts\python.exe -m experiments.run_experiment --all --seeds 42-51`
   - Run on the cluster: `docker exec spark-driver python -m experiments.run_experiment --config experiments/scenarios/vc_20.yaml --engine spark --mode trust_adaptive_ema`
   - Cross-engine parity: `python -m experiments.parity --scenario vc_20 --mode trust_adaptive_ema --seed 42`
   - Host venv is Python 3.13 (no PySpark there); the cluster image is Python 3.10. Keep all code 3.10-compatible.
6. **Reproducibility:** Keep deterministic `seed=42` defaults and keyed (order-independent) randomness; the full test suite must pass after every change. Commit code before producing reportable runs so each run records a clean `git_commit`.
