# Architecture Critique, Feasibility Audit & Phase-II Strategy

> **Purpose:** Before writing Phase-II code, this document captures an honest technical critique of our Phase-I architecture, identifies what **must** be fixed to survive viva/examiner scrutiny, and specifies the exact strategies to adopt in Phase II.

---

## 1. Are We Going in the Right Direction? (Honest Verdict)

**YES — the core research direction is valid, timely, and defensible, PROVIDED we fix five critical gaps in Phase II.**

- **Why it is valid:**
  1. Spark's lineage/WAL/checkpoint model genuinely has a **0% detection blind spot** against non-crashing Byzantine workers (already proven empirically in our 9 Phase-I experiments, including the *Byzantine Amplification Effect* where 5% input corruption destroys 100% of window summaries).
  2. Unlike **LAPUTA (2025)** and **SafeSpark (2021)**, which require AMD SEV-SNP / Intel SGX hardware, a **software-only** verification + trust + adaptive scheduling layer is practical on commodity clusters and Docker testbeds.
  3. Unlike **PBFT** ($3f+1$, $O(n^2)$) or **BFT-MapReduce / full replication** ($2\times$–$3\times$ cost), adaptive sampling + asymmetric trust + quarantine gives a tunable security–latency trade-off.
- **Why Phase I alone is NOT enough (and where examiners will attack):**
  Phase I only demonstrated *the attack succeeding against Native Spark*. It has **not yet demonstrated our defense working**, and several architectural claims need sharper engineering honesty.

---

## 2. Top 5 Critical Fixes Required in Phase II

### Fix #1: Produce Real Detection, Convergence & Overhead Tables (Highest Priority)
- **Current Gap:** Phase I (`Batch20_Report.pdf` Table 4.1) shows 9 attack runs where Spark marks `TASK SUCCESS`, and the Ground-Truth oracle catches them offline — **but there is zero empirical data showing Modules 3, 4, and 5 catching, scoring, recovering, or quarantining workers.**
- **Required Fix:** Phase II MUST generate Table 4.2+ from real executed experiments containing:
  - Attack Type & Intensity (`VALUE_CORRUPTION` 5%–50%, `WRONG_AGGREGATION`, `DROP_COMPUTATION`, `DELAY`, plus On-Off / Transient)
  - Detection Rate (**TPR / Recall**), **Precision**, **F1-Score**, and **False Positive Rate (FPR)**
  - **Detection Latency / Trust Convergence** (number of micro-batches before $T_e < 0.3$ / quarantine)
  - **Output Correctness Recovery Rate** (% of final sink outputs restored to $\pm 0.01$ accuracy)
  - **Throughput & Latency WITH Verification Active** (plus exact Verification Overhead % vs. Native Spark)
  - **Trust Trajectory Plot:** $T_e(t)$ over micro-batch IDs $1 \dots B$ for honest vs. Byzantine vs. On-Off executors.

### Fix #2: Be 100% Honest & Technically Accurate About "Scheduling" in Spark
- **The Technical Reality:**
  Spark's task-to-executor assignment happens **inside the JVM** (`TaskSchedulerImpl` $\rightarrow$ `CoarseGrainedSchedulerBackend`). From pure PySpark Python code, you **cannot** arbitrarily tell the Spark JVM which specific executor runs a task unless you use a JVM/Spark mechanism.
  If `assign_task(t, best_e)` is merely a Python dictionary/log inside a single-process simulator while claiming "we replaced Spark's scheduler," an alert systems examiner will immediately challenge it.
- **How to Solve This Properly (Two-Layer Strategy):**
  1. **Be explicit in terminology & architecture:**
     - **Layer A — Application-Level Trust-Aware Task Dispatcher (PySpark Micro-Batch / Partition Router):** Explicitly state that our control layer operates **non-invasively above Spark's JVM core** (zero Spark fork required). In our Dockerized multi-worker testbed and micro-batch engine, tasks/partitions are dispatched across explicit worker endpoints / logical executors (`spark-worker-1..N`) using priority score $S_e(t)$, AND we investigate/demonstrate Spark-native knobs:
       - `spark.excludeOnFailure.enabled=true` (Spark's built-in executor exclusion mechanism) / `RDD.preferredLocations` / `TaskContext` tracking inside `foreachBatch` / `mapPartitions`
       - Optional lightweight **JVM/Scala `StreamingQueryListener` / `SparkPlugin` bridge** if we want JVM-level executor exclusion hooks, OR clearly scoping the PySpark layer as **Application-Level Micro-Batch Partition Routing & Worker Quarantine** (not replacing `TaskSchedulerImpl`).
     - **Why this works for Viva:** Being transparent ("non-invasive control layer above Spark driver; avoids modifying Spark JVM internals, with experimental multi-executor validation on Docker") turns a potential gotcha into an intentional, cited systems-engineering strength (matching **Guardian's** design philosophy of simple external API integration without rewriting the engine!).

### Fix #3: Clarify Threat Model Boundaries Explicitly
- **What our system detects:** **Node-local / executor-specific Byzantine faults** (silent DRAM bit-flips, corrupted container/worker state, worker-level tampering, selective dropping, artificial worker stragglers) where at least $k$ independent workers remain honest ($f < n/2$ with trusted driver, or $f < n/3$ without).
- **What our system does NOT detect (state explicitly in §1.2.4 / Limitations):**
  - **Systematic software bugs in the driver's query logic:** If the query code itself has a bug, all verifiers execute the same buggy logic and agree on the wrong answer.
  - **Compromised Spark Driver or Kafka Broker:** Driver, Kafka offset log, and trust registry are in the Trusted Computing Base (TCB) — just as Guardian places the ResourceManager in the trusted tier.
  - **Full collusion beyond quorum threshold:** If $\ge \lceil (k+1)/2 \rceil$ selected verifiers collude with the primary executor on the same deterministic output.

### Fix #4: Add Mandatory Baseline Comparisons
Saying our approach is "lightweight" is unprovable without comparing against alternatives on the **exact same workload and cluster**:
1. **Baseline 0 — Native Spark Structured Streaming (`none`):** 0% overhead, 0% Byzantine detection.
2. **Baseline 1 — Spark Built-in Speculative Execution (`spark.speculation=true`):** Catches slow/straggler tasks (`DELAY`), but **cannot** catch `VALUE_CORRUPTION`, `WRONG_AGGREGATION`, or `DROP_COMPUTATION` because fast corrupted tasks finish before speculation triggers. (Crucial distinction!)
3. **Baseline 2 — Static Full Replication + Majority Voting ($2\times$ / $3\times$ BFT-MapReduce / Guardian style):** Replicate every task on $k$ executors and vote; achieves high correctness at $\sim 2\times$–$3\times$ compute/latency overhead.
4. **Baseline 3 — Static Random Sampling (No Trust / No Adaptation):** Fixed $p \in \{0.10, 0.25\}$ without EMA/Beta trust or quarantine — proves why *adaptive trust + quarantine* catches attackers faster with lower steady-state overhead than blind sampling.
5. **Proposed — Trust-Aware Adaptive Framework (`EMA` and `Beta-Bernoulli`):** Combines low steady-state overhead ($p_{\min} = 0.05$ for healthy workers) with rapid quarantine ($p_e \to 1.0$) and output correction.

### Fix #5: Upgrade Literature Survey & Adopt Pre-Commit Validation
1. **Add missing key citations** into Phase-II report & slides:
   - **Guardian (Purdue, 2021–2022):** Closest multi-framework CFT/BFT reliability manager evaluated on Spark.
   - **LAPUTA (NDSS 2025) & SafeSpark (2021):** Hardware-enclave Spark integrity (SEV-SNP / SGX) — contrast our software-only approach.
   - **PVDM (2025):** HMAC-SHA256 multiset accumulators on Spark 4.0 + Iceberg (~20% overhead on commit path).
   - **SparkLedger (2023–2024), V-MR (2020), Warden, Spark `RowBasedChecksum` & `spark.speculation`.**
2. **Adopt Two Strategic Improvements into Our Phase-II Design:**
   - **Improvement A — Pre-Commit Sink Verification & Recovery (from BIL-Spark & PVDM):** Don't just log a `MISMATCH` after poisoned aggregates are written to `ResultSink`. Buffer the micro-batch output until sampled/suspect verification completes; if `MISMATCH`, replace the poisoned aggregate with the **verifier majority-agreed value** *before* committing to the sink. (For unverified tasks in `HEALTHY` mode, also track residual risk vs. $p_e$ as an explicit security–latency trade-off!)
   - **Improvement B — Latency-Drift Anomaly Trigger ($D_e$ / `DELAY` Detection):** Since `DELAY` attacks produce **correct values** (`5/5` sensors accurate) while destroying throughput (`4.19x` drop), SHA-256 hash comparison alone will return `PASS`! Therefore, **Algorithm 1's `check_metadata_anomalies` MUST monitor per-executor latency drift $\Delta\tau_e$ (e.g., EWMA latency Z-score or threshold vs. baseline)** and feed timing violations into the trust/scheduling penalty (`-wD * De`), ensuring stragglers are also demoted/quarantined.
   - **Improvement C — Deterministic Partitioning & Re-Execution Input Provenance:** Independent re-execution only gives identical SHA-256 hashes if the verifier receives the **exact same partition slice `(batch_id, partition_id, event_range)`** with deterministic sorting/rounding. Ensure `streaming/` assigns explicit deterministic partition IDs before execution and verification.
