"""SparkEngine: the control plane on a real Spark 3.5.0 standalone cluster.

Results are labelled ``timing_kind = 'measured'`` (driver wall clock).

Per run:

1. Publish the deterministic workload once to a Kafka topic named after its
   content digest, with explicit partitions (reused by every mode and run with
   the same seed).
2. Start a SparkSession (one application per run). Wait for one executor on
   every worker host, ship the project code to the executors
   (``SparkContext.addPyFile``), and warm up one Python worker and Kafka
   consumer per executor.
3. Run a **Structured Streaming** query on Kafka with
   ``maxOffsetsPerTrigger = events_per_batch``. Spark owns triggering, offset
   tracking and checkpointing. In ``foreachBatch(df, batch_id)`` the driver
   reads the micro-batch's planned offset ranges from the batch's plan (no data
   read), checks them against ``batch_slices`` and hands them to the shared
   ``DefensePipeline``. The pipeline routes every primary, verifier and canary
   task to its executor (``SparkBackend``), verifies before commit, and the
   idempotent sink commits the batch exactly once.
4. Record everything through ``BaseEngine``, exactly as SimEngine does, plus
   the Spark audit tables (``spark_tasks``, ``spark_batches``,
   ``enforcement_events``).

What this does **not** do: replace Spark's JVM ``TaskSchedulerImpl``. Placement
is an application-level request (RDD preferred locations) that Spark honours
when the host is alive and free. Every deviation is recorded in
``spark_tasks.placement_honored``.

Run it inside the ``spark-driver`` container (``docker compose up -d``)::

    docker exec spark-driver python -m experiments.run_experiment \\
        --config experiments/scenarios/vc_20.yaml --engine spark --mode trust_adaptive_ema
"""
from __future__ import annotations

import json
import logging
import os
import shutil
import tempfile
import time
import zipfile
from typing import Dict, List, Optional

from core.config import Config
from engine.base_engine import BaseEngine, RunResult
from engine.spark_backend import SparkBackend
from engine.spark_rest import SparkRest
from engine.spark_tasks import planned_offsets
from producer.event_log import batch_slices
from producer.kafka_publisher import ensure_topic
from scheduler.enforcement import SparkEnforcer
from storage.repository import Repository
from verification.precommit import DefensePipeline

log = logging.getLogger(__name__)

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SHIPPED_PACKAGES = ("attacks", "core", "engine", "ground_truth", "producer", "scheduler", "trust", "verification")


def build_code_zip(dest_dir: str) -> str:
    """The control plane and task code as one zip for ``addPyFile`` (executors import from it)."""
    path = os.path.join(dest_dir, "fyp_code.zip")
    with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED) as zf:
        for pkg in SHIPPED_PACKAGES:
            for root, dirs, files in os.walk(os.path.join(REPO_ROOT, pkg)):
                dirs[:] = [d for d in dirs if d != "__pycache__"]
                for f in sorted(files):
                    if f.endswith(".py"):
                        full = os.path.join(root, f)
                        zf.write(full, os.path.relpath(full, REPO_ROOT))
    return path


class SparkEngine(BaseEngine):
    engine_name = "spark"
    timing_kind = "measured"

    def __init__(self, cfg: Config, repo: Optional[Repository] = None):
        super().__init__(cfg, repo)
        self.host_of = cfg.spark.hosts(self.executors)
        self.spark_batches: List[Dict] = []
        self._batch_error: Optional[BaseException] = None

    # ------------------------------------------------------------------ session
    def _session(self):
        from pyspark.sql import SparkSession

        cfg, sp, d = self.cfg, self.cfg.spark, self.cfg.defense
        n = len(self.executors)
        b = (SparkSession.builder.appName(f"fyp:{self.run_id}")
             .config("spark.driver.host", "spark-driver")
             .config("spark.driver.bindAddress", "0.0.0.0")
             .config("spark.dynamicAllocation.enabled", "false")
             .config("spark.executor.cores", "1")
             .config("spark.cores.max", str(n))
             .config("spark.executor.memory", sp.executor_memory)
             .config("spark.python.worker.reuse", "true")
             .config("spark.sql.shuffle.partitions", str(cfg.workload.partitions))
             .config("spark.ui.showConsoleProgress", "false"))
        if self.spec.speculation:
            # Spark's own speculative execution, parameterised like the SimEngine model.
            # Copies must be free to start on another host at once, so locality wait is 0.
            b = (b.config("spark.speculation", "true")
                 .config("spark.speculation.interval", "20ms")
                 .config("spark.speculation.multiplier", str(d.spec_multiplier))
                 .config("spark.speculation.quantile", str(d.spec_quantile))
                 .config("spark.speculation.minTaskRuntime", f"{int(d.spec_min_runtime_ms)}ms")
                 .config("spark.locality.wait", "0s"))
        else:
            b = b.config("spark.locality.wait", f"{int(round(sp.locality_wait_s * 1000))}ms")
        spark = b.getOrCreate()
        spark.sparkContext.setLogLevel("WARN")
        return spark

    def _await_executors(self, rest: SparkRest) -> Dict[str, str]:
        want = set(self.host_of.values())
        deadline = time.monotonic() + self.cfg.spark.startup_timeout_s
        while True:
            active = rest.active_executors()
            hosts = list(active.values())
            if set(hosts) >= want:
                if len(hosts) != len(set(hosts)):
                    raise RuntimeError(f"more than one executor per worker host: {active}")
                return active
            if time.monotonic() > deadline:
                raise RuntimeError(f"executors on {sorted(set(hosts))}, need {sorted(want)}")
            time.sleep(1.0)

    # ------------------------------------------------------------------ run
    def run(self) -> RunResult:
        cfg = self.cfg
        sink, rows = self._begin()
        spark = None
        workdir = tempfile.mkdtemp(prefix="fyp-spark-")
        try:
            topic = ensure_topic(cfg.spark.bootstrap, cfg.spark.topic_prefix, self.events, cfg.workload.partitions)
            spark = self._session()
            sc = spark.sparkContext
            rest = SparkRest(cfg.spark.ui_url, sc.applicationId, cfg.spark.rest_timeout_s)
            started = self._await_executors(rest)
            log.info("%s: executors %s", self.run_id, started)
            sc.addPyFile(build_code_zip(workdir))
            backend = SparkBackend(cfg, sc, rest, topic, self.attack, self.run_id)
            enforcer = SparkEnforcer(sc, rest, self.host_of, self.run_id)
            self.pipeline = DefensePipeline(cfg, backend, self.run_id, enforcer=enforcer)
            backend.warmup(cfg.workload.partitions)

            self._stream(spark, topic, sink, rows, workdir)
            if len(self.spark_batches) != cfg.num_batches:
                raise RuntimeError(f"processed {len(self.spark_batches)} micro-batches, "
                                   f"expected {cfg.num_batches}")
            rows["spark_tasks"] = backend.audit
            rows["spark_batches"] = self.spark_batches
            return self._finish(rows)
        except Exception:
            self._fail()
            raise
        finally:
            if spark is not None:
                spark.stop()
            shutil.rmtree(workdir, ignore_errors=True)

    def _stream(self, spark, topic: str, sink, rows, workdir: str) -> None:
        cfg = self.cfg

        def on_batch(df, batch_id: int) -> None:
            try:
                t0 = time.perf_counter()
                slices = planned_offsets(df)
                expected = batch_slices(cfg.workload, batch_id)
                ok = slices == expected
                row = {"run_id": self.run_id, "batch_id": batch_id, "wall_ms": None,
                       "offsets_json": json.dumps([list(s) for s in slices]), "offsets_ok": ok}
                self.spark_batches.append(row)
                if not ok:
                    raise RuntimeError(f"batch {batch_id}: Spark planned {slices}, expected {expected}")
                outcome = self.pipeline.process_batch(batch_id, slices)
                self._record(outcome, sink, rows)
                row["wall_ms"] = (time.perf_counter() - t0) * 1000.0
            except BaseException as exc:  # surface the Python error, not only Spark's wrapper
                self._batch_error = exc
                raise

        query = (spark.readStream.format("kafka")
                 .option("kafka.bootstrap.servers", cfg.spark.bootstrap)
                 .option("subscribe", topic)
                 .option("startingOffsets", "earliest")
                 .option("maxOffsetsPerTrigger", cfg.workload.events_per_batch)
                 .option("failOnDataLoss", "true")
                 .load()
                 .writeStream.foreachBatch(on_batch)
                 .option("checkpointLocation", os.path.join(workdir, "checkpoint"))
                 .queryName(f"fyp_{cfg.experiment.id}")
                 .start())
        try:
            query.processAllAvailable()
        except Exception:
            if self._batch_error is not None:
                raise self._batch_error
            raise
        finally:
            query.stop()
