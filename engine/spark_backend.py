"""SparkEngine's execution backend: real Spark jobs, REST-bound identities, measured time.

Implements ``engine.backend.ExecutionBackend`` so that the *same*
``DefensePipeline`` drives both engines.

Each phase of a micro-batch (primaries; verifiers; canaries) is one Spark job:

1. one partition per work item, with the routed executor's worker host as its
   preferred location (``engine.spark_tasks.routed_rdd``);
2. executors read their offset slice from Kafka and run ``execute_task``;
3. the driver binds every result to the executor that *really* produced it,
   using the status store (REST ``taskList``): partition index -> successful
   attempt -> host -> logical executor ``exec-k``. Placement that Spark did not
   honour is recorded, and credit or blame always goes to the real executor.
4. Task duration for latency drift is the driver-observed attempt duration
   (REST), never an executor's self-report.

``timing_kind = 'measured'``: phase times are wall-clock on the driver, from
job submission to bound results.
"""
from __future__ import annotations

import json
import time
from typing import Dict, List, Optional, Sequence, Tuple

from core.config import Config, DefenseSection
from core.events import Slice
from engine.backend import WorkItem
from engine.kafka_io import read_slice
from engine.spark_rest import SparkRest
from engine.spark_tasks import decode, make_task_fn, payload, routed_rdd
from engine.task_fn import TaskOutput, TaskSpec, execute_task

DRIVER = "driver"


class BindingError(RuntimeError):
    pass


class SparkBackend:
    timing_kind = "measured"

    def __init__(self, cfg: Config, sc, rest: SparkRest, topic: str, attack, run_id: str):
        self.cfg = cfg
        self.sc = sc
        self.rest = rest
        self.topic = topic
        self.run_id = run_id
        self.host_of: Dict[str, str] = cfg.spark.hosts(list(cfg.cluster.executors))
        self.exec_of: Dict[str, str] = {h: e for e, h in self.host_of.items()}
        self.task_fn = make_task_fn(cfg.spark.bootstrap, topic, attack, self.exec_of, cfg.spark.kafka_timeout_ms)
        self.audit: List[Dict] = []
        self._seq = 0

    # ------------------------------------------------------------------ core: one routed job
    def _job(self, batch_id: int, items: Sequence[WorkItem], phase: str
             ) -> Tuple[List[TaskOutput], List[TaskOutput], float]:
        """Run ``items`` as one Spark job. Returns ``(bound outputs in item order,
        speculative attempts, phase_ms)``."""
        if not items:
            return [], [], 0.0
        self._seq += 1
        group = f"fyp-{self._seq}"
        self.sc.setJobGroup(group, f"{self.run_id} batch {batch_id} {phase}")
        t0 = time.perf_counter()
        raw = routed_rdd(self.sc, [payload(batch_id, it.slice, it.role, it.replica) for it in items],
                         [self.host_of[it.executor_id] for it in items]
                         ).mapPartitionsWithIndex(self.task_fn).collect()
        attempts = self.rest.attempts_for_group(self.sc, group, len(items))
        phase_ms = (time.perf_counter() - t0) * 1000.0

        results = [json.loads(r) for r in raw]
        if len(results) != len(items) or any(r["index"] != i for i, r in enumerate(results)):
            raise BindingError(f"{group}: expected one result per partition, got {len(results)}")
        by_index: Dict[int, List[Dict]] = {}
        for a in attempts:
            by_index.setdefault(a["index"], []).append(a)

        outputs: List[TaskOutput] = []
        speculative: List[TaskOutput] = []
        for i, (item, res) in enumerate(zip(items, results)):
            atts = sorted(by_index.get(i, []), key=lambda a: a["attempt"])
            succ = [a for a in atts if a["status"] == "SUCCESS"]
            win = next((a for a in succ if a["taskId"] == res["task_id"]), None)
            if win is None and len(succ) == 1:
                win = succ[0]  # self-reported task id disagrees: trust the status store
            if win is None:
                raise BindingError(f"{group}: cannot bind partition {i} ({len(succ)} successful attempts)")
            executor_id = self.exec_of.get(win["host"])
            if executor_id is None:
                raise BindingError(f"{group}: task ran on unknown host {win['host']!r}")
            out = decode(res, executor_id)
            if win.get("speculative"):
                out.spec = TaskSpec(out.spec.batch_id, out.spec.slice, "speculative", 1)
            out.duration_ms = float(win.get("duration") or 0.0)
            out.extra.update(host=win["host"], requested_executor=item.executor_id,
                             self_ms=res["self_ms"], spark_task_id=win["taskId"])
            outputs.append(out)
            for a in atts:
                is_win = a is win
                a_exec = self.exec_of.get(a.get("host"), a.get("host"))
                self.audit.append({
                    "run_id": self.run_id, "batch_id": batch_id, "phase": phase,
                    "partition_id": item.slice.partition, "role": item.role, "replica": item.replica,
                    "requested_executor": item.executor_id, "executor_id": a_exec,
                    "spark_executor_id": a.get("executorId"), "rest_host": a.get("host"),
                    "self_host": res["host"] if is_win else None, "stage_id": a["stageId"],
                    "task_id": a["taskId"], "attempt": a["attempt"], "speculative": bool(a.get("speculative")),
                    "status": a["status"], "winner": is_win, "duration_ms": a.get("duration"),
                    "self_ms": res["self_ms"] if is_win else None,
                    "placement_honored": a_exec == item.executor_id,
                    "identity_match": (res["host"] == a.get("host")) if is_win else None})
                if a.get("speculative"):
                    if is_win:
                        speculative.append(out)
                    else:  # Spark discarded this copy's result: cost is real, output unknown
                        stub = TaskOutput(spec=TaskSpec(batch_id, item.slice, "speculative", 1),
                                          executor_id=a_exec, partials={}, input_count=item.slice.size,
                                          processed_count=0)
                        stub.duration_ms = float(a.get("duration") or 0.0)
                        stub.extra.update(host=a.get("host"), no_output=True)
                        speculative.append(stub)
        return outputs, speculative, phase_ms

    # ------------------------------------------------------------------ ExecutionBackend
    def run_primaries(self, batch_id: int, items: Sequence[WorkItem],
                      speculation: Optional[DefenseSection]) -> Tuple[List[TaskOutput], List[TaskOutput], float]:
        # speculation (when on) is Spark's own: spark.speculation is set on the session
        return self._job(batch_id, items, "primary")

    def run_tasks(self, batch_id: int, items: Sequence[WorkItem]) -> Tuple[List[TaskOutput], float]:
        phase = items[0].role if items else "verify"
        outputs, _, phase_ms = self._job(batch_id, items, phase)
        return outputs, phase_ms

    def driver_recompute(self, batch_id: int, s: Slice) -> Tuple[TaskOutput, float]:
        t0 = time.perf_counter()
        records = read_slice(self.cfg.spark.bootstrap, self.topic, s, self.cfg.spark.kafka_timeout_ms)
        out = execute_task(TaskSpec(batch_id, s, DRIVER), records, DRIVER, None)
        ms = (time.perf_counter() - t0) * 1000.0
        out.duration_ms = ms
        out.extra["host"] = "spark-driver"
        return out, ms

    def warmup(self, partitions: int) -> float:
        """One task per worker host so every executor has a Python worker and a Kafka
        consumer before batch 0 (first-task start-up is not a straggler)."""
        items = [WorkItem(Slice(i % partitions, 0, 1), e, "warmup") for i, e in enumerate(self.host_of)]
        _, _, ms = self._job(-1, items, "warmup")
        return ms
