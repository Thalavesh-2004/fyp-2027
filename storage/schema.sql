-- Phase-II schema (v2). One row in `experiments` per run; every other table is keyed by run_id.
-- `timing_kind` tells whether latency figures were MODELED (SimEngine virtual clock)
-- or MEASURED (wall clock on the Docker Spark cluster). Never mix them in one table or plot.

CREATE TABLE IF NOT EXISTS schema_info (
    key   TEXT PRIMARY KEY,
    value TEXT
);
INSERT OR IGNORE INTO schema_info (key, value) VALUES ('version', '2');

CREATE TABLE IF NOT EXISTS experiments (
    run_id              TEXT PRIMARY KEY,
    experiment_id       TEXT NOT NULL,
    name                TEXT,
    engine              TEXT NOT NULL,          -- sim | spark
    defense_mode        TEXT NOT NULL,
    trust_model         TEXT,
    seed                INTEGER NOT NULL,
    repetition          INTEGER NOT NULL,
    git_commit          TEXT,
    config_hash         TEXT NOT NULL,
    config_json         TEXT NOT NULL,
    n_executors         INTEGER,
    n_partitions        INTEGER,
    total_events        INTEGER,
    events_per_batch    INTEGER,
    num_batches         INTEGER,
    attack_type         TEXT,
    attack_variant      TEXT,
    attack_intensity    REAL,
    byzantine_executors TEXT,                   -- JSON list
    coordination        TEXT,
    schedule_type       TEXT,
    timing_kind         TEXT NOT NULL,          -- modeled | measured
    started_at          TEXT,
    completed_at        TEXT,
    status              TEXT NOT NULL           -- running | completed | failed
);

CREATE TABLE IF NOT EXISTS batches (
    run_id             TEXT NOT NULL,
    batch_id           INTEGER NOT NULL,
    n_events           INTEGER,
    latency_ms         REAL,
    compute_ms         REAL,
    verify_ms          REAL,
    commit_ms          REAL,
    tasks_primary      INTEGER,
    tasks_verify       INTEGER,
    records_reexecuted INTEGER,
    PRIMARY KEY (run_id, batch_id)
);

CREATE TABLE IF NOT EXISTS tasks (
    id                INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id            TEXT NOT NULL,
    batch_id          INTEGER NOT NULL,
    partition_id      INTEGER NOT NULL,
    role              TEXT NOT NULL,            -- primary | verifier | canary
    replica           INTEGER NOT NULL DEFAULT 0,
    executor_id       TEXT NOT NULL,
    host              TEXT,
    offset_start      INTEGER NOT NULL,
    offset_end        INTEGER NOT NULL,
    input_count       INTEGER,
    processed_count   INTEGER,
    duration_ms       REAL,
    output_hash       TEXT,
    -- injector labels (testbed bookkeeping, never read by defences)
    attack_active     INTEGER,
    attack_type       TEXT,
    records_modified  INTEGER,
    records_dropped   INTEGER,
    partials_forged   INTEGER,
    injected_delay_ms INTEGER,
    -- oracle labels
    tampered          INTEGER,                  -- output differs from ground truth
    delayed           INTEGER
);
CREATE INDEX IF NOT EXISTS idx_tasks_run_batch ON tasks (run_id, batch_id);

CREATE TABLE IF NOT EXISTS verification_votes (
    id                 INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id             TEXT NOT NULL,
    batch_id           INTEGER NOT NULL,
    partition_id       INTEGER NOT NULL,
    verifier_executor  TEXT NOT NULL,
    output_hash        TEXT,
    eligible           INTEGER,                 -- not primary, not quarantined, distinct
    counted            INTEGER                  -- used among the first k eligible votes
);

CREATE TABLE IF NOT EXISTS verification_events (
    id               INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id           TEXT NOT NULL,
    batch_id         INTEGER NOT NULL,
    partition_id     INTEGER NOT NULL,
    primary_executor TEXT NOT NULL,
    trigger          TEXT,                      -- sampled | suspect | invariant | timing | canary | replication
    verdict          TEXT,                      -- PASS | FAIL | INVARIANT_FAIL | LATE (timing; not integrity)
    reason           TEXT,                      -- quorum | tie_broken | fallback | driver_only | z=.. (LATE)
    k_requested      INTEGER,
    k_obtained       INTEGER,
    driver_fallback  INTEGER,
    recovered        INTEGER,
    primary_hash     TEXT,
    agreed_hash      TEXT,
    verify_ms        REAL
);
CREATE INDEX IF NOT EXISTS idx_vevents_run ON verification_events (run_id, batch_id);

CREATE TABLE IF NOT EXISTS trust_history (
    run_id         TEXT NOT NULL,
    batch_id       INTEGER NOT NULL,
    executor_id    TEXT NOT NULL,
    model          TEXT,
    trust          REAL,
    alpha          REAL,
    beta           REAL,
    timeliness_d   REAL,
    latency_z      REAL,
    tier           TEXT,
    sampling_p     REAL,
    priority_score REAL,
    PRIMARY KEY (run_id, batch_id, executor_id)
);

CREATE TABLE IF NOT EXISTS scheduler_events (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id      TEXT NOT NULL,
    batch_id    INTEGER NOT NULL,
    executor_id TEXT NOT NULL,
    action      TEXT NOT NULL,                  -- DEMOTE | PROMOTE | QUARANTINE | PROBE | READMIT | EVICT
    reason      TEXT
);

CREATE TABLE IF NOT EXISTS pi_controller_log (
    run_id       TEXT NOT NULL,
    batch_id     INTEGER NOT NULL,
    setpoint     REAL,
    measured     REAL,
    error        REAL,
    integral     REAL,
    output_scale REAL,
    PRIMARY KEY (run_id, batch_id)
);

CREATE TABLE IF NOT EXISTS committed_outputs (
    run_id                 TEXT NOT NULL,
    batch_id               INTEGER NOT NULL,
    sensor_id              TEXT NOT NULL,
    count                  INTEGER,
    t_sum                  INTEGER,
    t_min                  INTEGER,
    t_max                  INTEGER,
    t_sumsq                INTEGER,
    h_sum                  INTEGER,
    h_min                  INTEGER,
    h_max                  INTEGER,
    h_sumsq                INTEGER,
    partitions_verified    INTEGER,
    partitions_recovered   INTEGER,
    PRIMARY KEY (run_id, batch_id, sensor_id)
);

CREATE TABLE IF NOT EXISTS oracle_eval (
    run_id            TEXT NOT NULL,
    batch_id          INTEGER NOT NULL,
    sensor_id         TEXT NOT NULL,
    correct           INTEGER NOT NULL,
    bad_fields        TEXT,
    expected_avg_temp REAL,
    committed_avg_temp REAL,
    PRIMARY KEY (run_id, batch_id, sensor_id)
);

CREATE TABLE IF NOT EXISTS run_summary (
    run_id                    TEXT PRIMARY KEY,
    timing_kind               TEXT NOT NULL,
    tasks_primary             INTEGER,
    tasks_attacked            INTEGER,
    tasks_tampered            INTEGER,
    tasks_delayed             INTEGER,
    tampered_task_rate        REAL,
    cells_total               INTEGER,
    cells_corrupted           INTEGER,
    committed_corruption_rate REAL,
    final_sensors_correct     INTEGER,
    final_sensors_total       INTEGER,
    tasks_flagged             INTEGER,
    true_positives            INTEGER,
    false_positives           INTEGER,
    false_negatives           INTEGER,
    true_negatives            INTEGER,
    precision                 REAL,
    recall                    REAL,
    f1                        REAL,
    fpr                       REAL,
    tampered_recovered        INTEGER,
    recovery_rate             REAL,
    batches_to_quarantine     INTEGER,
    records_reexecuted        INTEGER,
    reexec_fraction           REAL,
    latency_avg_ms            REAL,
    latency_p95_ms            REAL,
    throughput_eps            REAL,
    metrics_json              TEXT NOT NULL
);

-- ---------------------------------------------------------------- SparkEngine audit (Stage 2)
-- One row per Spark task *attempt* that the control plane dispatched: where it was routed,
-- where the driver's status store says it ran, and whether the two agree.
CREATE TABLE IF NOT EXISTS spark_tasks (
    id                 INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id             TEXT NOT NULL,
    batch_id           INTEGER NOT NULL,
    phase              TEXT NOT NULL,           -- primary | verify | canary | warmup
    partition_id       INTEGER NOT NULL,
    role               TEXT NOT NULL,
    replica            INTEGER,
    requested_executor TEXT,                    -- routed to (logical id)
    executor_id        TEXT,                    -- ran on, from REST host (logical id)
    spark_executor_id  TEXT,                    -- ephemeral Spark id
    rest_host          TEXT,
    self_host          TEXT,                    -- what the task reported (cross-check only)
    stage_id           INTEGER,
    task_id            INTEGER,
    attempt            INTEGER,
    speculative        INTEGER,
    status             TEXT,
    winner             INTEGER,                 -- the attempt whose result Spark returned
    duration_ms        REAL,                    -- driver-observed (REST), used by drift detection
    self_ms            REAL,                    -- executor-reported read+compute time (diagnostic only)
    placement_honored  INTEGER,
    identity_match     INTEGER
);
CREATE INDEX IF NOT EXISTS idx_spark_tasks_run ON spark_tasks (run_id, batch_id);

-- Wall-clock of each foreachBatch call and the offsets Spark planned for it.
CREATE TABLE IF NOT EXISTS spark_batches (
    run_id       TEXT NOT NULL,
    batch_id     INTEGER NOT NULL,
    wall_ms      REAL,
    offsets_json TEXT,
    offsets_ok   INTEGER,                       -- planned offsets == batch_slices(workload, batch)
    PRIMARY KEY (run_id, batch_id)
);

-- Cluster-level enforcement actions (EVICT -> killExecutor; operator readmission).
CREATE TABLE IF NOT EXISTS enforcement_events (
    id                 INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id             TEXT NOT NULL,
    batch_id           INTEGER NOT NULL,
    executor_id        TEXT NOT NULL,
    host               TEXT,
    action             TEXT NOT NULL,           -- KILL_EXECUTOR | REQUEST_TOTAL_EXECUTORS
    spark_executor_ids TEXT,
    returned           INTEGER,
    effective          INTEGER,
    detail             TEXT
);
