"""How a tier decision becomes an effect on the cluster.

Placement itself is enforced the same way in both engines: the control plane
decides which executor runs each primary, verifier and canary, and the engine
routes the task there. SimEngine routes exactly. SparkEngine routes through
``RDD`` preferred locations (``SparkContext.makeRDD`` with one host per
element), so Spark's own JVM scheduler (``TaskSchedulerImpl``, which we do not
replace) runs the task on that worker host when it can. The executor that
actually ran each task is read back from the driver's status store (REST
``taskList``), never from the executor itself, and that executor gets the
credit or the blame.

Tier effects:

* **QUARANTINE** is logical in both engines: no primary or verifier work is
  routed to the executor, its votes are discarded, and only canaries go to it.
* **EVICT** removes the executor from the cluster.
  - SimEngine (``SimRouter``): logical, nothing more to do.
  - SparkEngine (``SparkEnforcer``): ``SparkContext.killExecutor`` on every
    Spark executor of the evicted worker host. In standalone mode this also
    lowers the application's executor target, so the master does not relaunch
    it (Stage 2.0 spike). Capacity is deliberately *not* restored, because the
    only free slot is on the evicted host.
  - Re-admission of an evicted host is an operator action
    (``SparkEnforcer.readmit``): ``requestTotalExecutors(N)``. The policy then
    treats the host as SUSPECT, so every output is verified. ``requestExecutors(+1)``
    does not work here, because the target starts at 0 in standalone mode.

Identity is the worker host (``exec-k`` <-> ``spark-worker-k``). Spark executor
IDs are ephemeral and change on relaunch.
"""
from __future__ import annotations

import time
from typing import Dict, List


class SimRouter:
    """Logical enforcement: the pipeline consults the policy before routing any work."""

    name = "sim_router"

    def evict(self, batch_id: int, executor_ids: List[str]) -> List[Dict]:
        return []  # logical eviction: the policy marks the executor EVICTED and routes nothing to it


class SparkEnforcer:
    name = "spark_kill_executor"

    def __init__(self, sc, rest, host_of: Dict[str, str], run_id: str, timeout_s: float = 30.0):
        self.sc = sc
        self.rest = rest
        self.host_of = host_of
        self.run_id = run_id
        self.timeout_s = timeout_s

    def _row(self, batch_id: int, executor_id: str, action: str, spark_ids: List[str], returned: bool,
             effective: bool, detail: str) -> Dict:
        return {"run_id": self.run_id, "batch_id": batch_id, "executor_id": executor_id,
                "host": self.host_of[executor_id], "action": action, "spark_executor_ids": ",".join(spark_ids),
                "returned": returned, "effective": effective, "detail": detail}

    def evict(self, batch_id: int, executor_ids: List[str]) -> List[Dict]:
        rows = []
        for e in executor_ids:
            host = self.host_of[e]
            spark_ids = sorted(sid for sid, h in self.rest.active_executors().items() if h == host)
            t0 = time.monotonic()
            returned = all(bool(self.sc._jsc.sc().killExecutor(sid)) for sid in spark_ids)
            while time.monotonic() - t0 < self.timeout_s:
                if not any(h == host for h in self.rest.active_executors().values()):
                    break
                time.sleep(0.2)
            gone = not any(h == host for h in self.rest.active_executors().values())
            rows.append(self._row(batch_id, e, "KILL_EXECUTOR", spark_ids, returned, gone,
                                  f"removed after {time.monotonic() - t0:.1f}s" if gone else "still registered"))
        return rows

    def readmit(self, batch_id: int, executor_ids: List[str], total_executors: int) -> List[Dict]:
        """Operator action: restore capacity (lands on the freed worker slot)."""
        jvm = self.sc._jvm
        empty = jvm.org.apache.spark.api.python.PythonUtils.toScalaMap(jvm.java.util.HashMap())
        returned = bool(self.sc._jsc.sc().requestTotalExecutors(total_executors, 0, empty))
        t0 = time.monotonic()
        while time.monotonic() - t0 < self.timeout_s:
            if len(self.rest.active_executors()) >= total_executors:
                break
            time.sleep(0.5)
        active = self.rest.active_executors()
        rows = []
        for e in executor_ids:
            ids = sorted(sid for sid, h in active.items() if h == self.host_of[e])
            rows.append(self._row(batch_id, e, "REQUEST_TOTAL_EXECUTORS", ids, returned, bool(ids),
                                  f"target={total_executors}, active={len(active)}"))
        return rows
