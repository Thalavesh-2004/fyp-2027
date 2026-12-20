"""SimEngine: deterministic micro-batch engine over N logical executors.

**This is a simulation**, and every result it produces is labelled
``timing_kind = 'modeled'``.

* Input comes from an ``EventLog`` with Kafka semantics (partition / offset
  slices). Batches are identical to Spark's Kafka source with
  ``maxOffsetsPerTrigger = events_per_batch`` on a pre-loaded topic (checked on
  the real cluster in Stage 2).
* Tasks run the same ``engine.task_fn.execute_task`` as Spark executors.
* Latency comes from a deterministic cost model (``engine.sim_backend``), not
  wall clock. Measured latency comes only from SparkEngine.
* Every defence mode, ``none`` included, runs through the shared control plane
  (``verification.precommit.DefensePipeline``) that SparkEngine also uses.

Run bookkeeping (oracle labels, sink, evaluation) is shared with SparkEngine in
``engine.base_engine``.
"""
from __future__ import annotations

import logging
from typing import Optional

from core.config import Config
from engine.base_engine import BaseEngine, RunResult
from engine.sim_backend import SimBackend
from producer.event_log import batch_slices
from scheduler.enforcement import SimRouter
from storage.repository import Repository
from verification.precommit import DefensePipeline

log = logging.getLogger(__name__)

__all__ = ["SimEngine", "RunResult"]


class SimEngine(BaseEngine):
    engine_name = "sim"
    timing_kind = "modeled"

    def __init__(self, cfg: Config, repo: Optional[Repository] = None):
        super().__init__(cfg, repo)
        self.backend = SimBackend(cfg, self.log, self.attack)
        self.pipeline = DefensePipeline(cfg, self.backend, self.run_id, enforcer=SimRouter())

    def run(self) -> RunResult:
        sink, rows = self._begin()
        try:
            for batch_id in range(self.cfg.num_batches):
                outcome = self.pipeline.process_batch(batch_id, batch_slices(self.cfg.workload, batch_id))
                self._record(outcome, sink, rows)
            return self._finish(rows)
        except Exception:
            self._fail()
            raise
