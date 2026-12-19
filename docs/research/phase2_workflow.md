# Phase-II Execution Roadmap & Claude Code Workflow

This document defines the exact sequence for completing the research project using Claude Code (`e:\FYP\fyp-2027`).

---

## Pre-Flight Checklist (User Actions Before Starting)
1. `context.md` has already been archived to `docs/phase1/phase1_spec.md` so it does not contradict Phase II.
2. Verify existing Phase-I tests pass and commit a clean Phase-I snapshot:
   ```powershell
   cd e:\FYP\fyp-2027
   .\venv\Scripts\pytest.exe tests -v
   git status
   git add -A
   git commit -m "chore: organize repo and add Phase-II CLAUDE knowledge base"
   ```
3. **Always start each Claude Code session in Plan Mode (`Shift+Tab` twice)** for design/implementation tasks, and run **`/clear`** between stages so context stays sharp.

---

## Stage 0 — Full Understanding, Architecture Review & Discussion (DO THIS FIRST, NO CODE EDITS YET)
**Goal:** Have Claude Code inspect the entire codebase (`e:\FYP\fyp-2027`), the Phase-1 reports digest (`@docs/phase1/phase1_reports_summary.md`), the exact Phase-2 LaTeX templates (`e:\FYP\PPT&REPORTS\Phase-2\Review-1-LaTeX-Template\`), and `@docs/research/architecture_strategy.md` + `@docs/research/literature_survey.md`.

**Mandatory Review & Discussion Output Before Coding:**
1. Explain the current Phase-I codebase + Phase-I report findings clearly so the user confirms shared understanding.
2. Critique the architecture honestly: what works, what breaks under real multi-worker Spark, and exact design decisions for:
   - Deterministic multi-executor partition routing vs. Spark JVM `TaskSchedulerImpl` / `spark.excludeOnFailure`
   - Pre-commit sink verification & majority-output recovery (BIL-Spark/PVDM insights)
   - Latency-drift (`DELAY`) anomaly detection alongside SHA-256 hash verification
   - The 4 ablation baselines (`none`, `spark_speculation`, `full_replication`, `static_sampling`) vs. `trust_adaptive` (`EMA` and `BETA`)
3. Map out the exact Phase-2 implementation modules (`verification/`, `trust/`, `scheduler/`), SQLite schema changes, tests, and how everything feeds into the exact Phase-2 Review I LaTeX Report & PPT templates (`p2r1_reviewreport.tex`, `P2R1_Presentation_Template.tex`).
4. **Pause and discuss all suggestions/trade-offs with the user** — only begin Stage 1 implementation after user approval.

---

## Stage 1 — Multi-Executor Partitioning & Core Phase-II Engines
1. Upgrade `streaming/streaming_app.py` and `streaming/transformations.py` so micro-batches partition deterministically across an explicit multi-worker executor pool (`spark-worker-1`, `spark-worker-2`, `spark-worker-3`, configurable `worker_count`), honoring `target_workers` accurately.
2. Implement **Module 3 (`verification/`)**:
   - `canonicalizer.py`: canonical JSON + float rounding + SHA-256 hashing
   - `detector.py`: Algorithm 1 (metadata + latency-drift anomaly check + adaptive sampling $p_e$)
   - `verifier.py`: Algorithm 2 (multi-verifier selection $k \in \{1,2,3\}$, independent re-execution, majority hash agreement, recovered consensus output)
3. Implement **Module 4 (`trust/`)**:
   - `trust_registry.py`: Algorithm 3 supporting both `EMA` ($\alpha_{\text{pass}}=0.20, \alpha_{\text{fail}}=0.50$) and `BETA` (Beta-Bernoulli) modes + trust history logging.
4. Implement **Module 5 (`scheduler/`)**:
   - `policy.py`: Algorithm 4 (`HEALTHY`, `DEGRADED`, `SUSPECT`, `QUARANTINE` tiers)
   - `adaptive_scheduler.py`: Algorithm 5 (priority score $S_e = 0.50T_e + 0.25(1-L_e) - 0.15D_e + 0.10F_e$, quarantine filtering, anti-starvation fairness, periodic canary/probe tasks).
5. Unit tests in `tests/unit/` covering all edge cases.

---

## Stage 2 — Closed-Loop Integration, Baselines & Live Spark/Kafka Runner
1. Extend `database/schema.sql` & `database/database.py` for `trust_history`, `verification_events`, and Phase-II summary metrics.
2. Wire closed-loop execution + pre-commit sink replacement into `SparkByzantineStreamingApp` and `ExperimentManager`.
3. Support ablation modes via `defense.mode` in YAML configs:
   - `none` (Native Spark)
   - `spark_speculation` (latency/straggler mitigation baseline)
   - `full_replication` (static $k$-replication + majority vote, Guardian/BFT-MapReduce style)
   - `static_sampling` (fixed $p$ without trust/quarantine)
   - `trust_adaptive` (`ema` and `beta` variants)
4. Add `streaming/spark_kafka_runner.py` (`pyspark==3.5.0` `spark.readStream` + `kafka` + `foreachBatch`) and validate against the live `docker-compose.yml` cluster (`docker compose up -d`).
5. Integration tests in `tests/integration/test_closed_loop.py`.

---

## Stage 3 — Full Benchmark Matrix, Plots & Interactive Dashboard
1. Run controlled experiments across:
   - All 4 attacks (`VALUE_CORRUPTION` 5%–50%, `WRONG_AGGREGATION` 20%, `DROP_COMPUTATION` 20%, `DELAY` 20%)
   - Dynamic adversaries: On-Off / Sleeper attacker and transient fault recovery
   - All 5 defense modes (`none`, `spark_speculation`, `full_replication`, `static_sampling`, `trust_adaptive`)
2. Verify all metrics are persisted in `output/experiments.db` and `output/experiment_results/*/metrics.json`.
3. Update `analysis/plots.py` & `dashboard/generate_dashboard.py` with Phase-II charts:
   - Trust score trajectory $T_e(t)$ per executor over batches
   - Output corruption & recovery rate comparison across baselines
   - Throughput & latency overhead (% vs. Native Spark and vs. Full Replication)
   - Precision, Recall, F1, FPR, and Batches-to-Quarantine summary table.

---

## Stage 4 — Phase-2 Review I Report & Presentation (LaTeX)
1. Populate `e:\FYP\PPT&REPORTS\Phase-2\Review-1-LaTeX-Template\Report\p2r1_reviewreport.tex` and `Presentation\P2R1_Presentation_Template.tex`.
2. Incorporate all Top 5 Viva fixes:
   - Real detection/convergence/overhead results tables (from `experiments.db`)
   - Explicit node-local threat model & TCB assumptions
   - Honest distinction between non-invasive driver/application-level dispatch and Spark JVM internals
   - Baseline comparisons (`full_replication`, `spark.speculation`, `static_sampling`)
   - Expanded literature survey (Guardian, LAPUTA, SafeSpark, PVDM, SparkLedger, Warden, `RowBasedChecksum`).
3. Compile both LaTeX documents cleanly to PDF.
