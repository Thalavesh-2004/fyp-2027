"""How a tier decision becomes an effect on the cluster.

* **SimRouter** (SimEngine): enforcement is exact. A quarantined or evicted
  executor is simply never given primary or verifier work (the router *is* the
  scheduler).
* **SparkEnforcer** (Stage 2): Spark's JVM scheduler places tasks. The control
  layer above it enforces quarantine by (1) never committing a quarantined
  executor's output without a quorum, (2) discarding its verifier votes, and
  (3) EVICT through ``SparkContext.killExecutors``, only if the Stage-2.0 spike
  shows that this works on our standalone cluster. Otherwise eviction falls back
  to ``spark.excludeOnFailure`` plus self-fencing, documented as effective for
  faulty nodes but not malicious ones.
"""
from __future__ import annotations

from typing import List


class SimRouter:
    """Logical enforcement: the pipeline consults the policy before routing any work."""

    name = "sim_router"

    def evict(self, executor_ids: List[str]) -> bool:
        return True  # logical eviction: the policy marks the executor EVICTED and routes nothing to it
