"""SimEngine's execution backend: logical executors on a modeled clock.

Cost model (``sim_timing``): a task costs ``task_overhead_ms + per_record_us *
records`` plus any injected DELAY. Executors run in parallel and tasks on one
executor run back to back, so a phase lasts as long as the busiest executor's
queue. The driver re-executes on its own sequential queue.

``spark_speculation`` is modeled on Spark's rule. Once ``spec_quantile`` of
the tasks have finished, a task running longer than ``spec_multiplier`` × the
median finished duration (and at least ``spec_min_runtime_ms``) gets a copy on
the earliest-free other executor. Whichever finishes first wins. This is a
model; in cluster mode the real ``spark.speculation`` is used.
"""
from __future__ import annotations

import math
from typing import Dict, List, Optional, Sequence, Tuple

from attacks.model import AttackModel
from core import drng
from core.config import Config, DefenseSection
from core.events import Slice
from engine.backend import WorkItem
from engine.task_fn import TaskOutput, TaskSpec, execute_task
from producer.event_log import EventLog

DRIVER = "driver"


class SimBackend:
    timing_kind = "modeled"

    def __init__(self, cfg: Config, log: EventLog, attack: AttackModel):
        self.cfg = cfg
        self.log = log
        self.attack = attack
        self.executors = list(cfg.cluster.executors)

    def _cost(self, out: TaskOutput) -> float:
        t = self.cfg.sim_timing
        return t.task_overhead_ms + t.per_record_us * out.input_count / 1000.0 + out.injected_delay_ms

    def _execute(self, batch_id: int, item: WorkItem) -> TaskOutput:
        spec = TaskSpec(batch_id, item.slice, item.role, item.replica)
        attack = None if item.executor_id == DRIVER else self.attack
        out = execute_task(spec, self.log.read(item.slice), item.executor_id, attack, sleep=None)
        out.duration_ms = self._cost(out)
        return out

    # ------------------------------------------------------------------
    def run_tasks(self, batch_id: int, items: Sequence[WorkItem]) -> Tuple[List[TaskOutput], float]:
        queue: Dict[str, float] = {}
        outputs = []
        for item in items:
            out = self._execute(batch_id, item)
            start = queue.get(item.executor_id, 0.0)
            queue[item.executor_id] = start + out.duration_ms
            out.extra["start_ms"], out.extra["finish_ms"] = start, queue[item.executor_id]
            outputs.append(out)
        return outputs, max(queue.values()) if queue else 0.0

    def driver_recompute(self, batch_id: int, s: Slice) -> Tuple[TaskOutput, float]:
        out = self._execute(batch_id, WorkItem(s, DRIVER, "driver"))
        return out, out.duration_ms

    def run_primaries(self, batch_id: int, items: Sequence[WorkItem],
                      speculation: Optional[DefenseSection]) -> Tuple[List[TaskOutput], List[TaskOutput], float]:
        outputs, phase_ms = self.run_tasks(batch_id, items)
        if speculation is None or not outputs:
            return outputs, [], phase_ms
        return self._speculate(batch_id, outputs, speculation)

    def _speculate(self, batch_id: int, outputs: List[TaskOutput], d: DefenseSection
                   ) -> Tuple[List[TaskOutput], List[TaskOutput], float]:
        finishes = sorted(o.extra["finish_ms"] for o in outputs)
        n = len(outputs)
        gate_idx = max(1, math.floor(d.spec_quantile * n)) - 1
        gate_time = finishes[gate_idx]
        finished_durations = sorted(o.duration_ms for o in outputs if o.extra["finish_ms"] <= gate_time)
        mid = len(finished_durations) // 2
        median = (finished_durations[mid] if len(finished_durations) % 2
                  else (finished_durations[mid - 1] + finished_durations[mid]) / 2.0)
        threshold = max(d.spec_multiplier * median, d.spec_min_runtime_ms)

        free_at: Dict[str, float] = {e: 0.0 for e in self.executors}
        for o in outputs:
            free_at[o.executor_id] = max(free_at[o.executor_id], o.extra["finish_ms"])

        winners: List[TaskOutput] = []
        attempts: List[TaskOutput] = []
        for o in outputs:
            start, finish = o.extra["start_ms"], o.extra["finish_ms"]
            if finish <= gate_time or o.duration_ms <= threshold:
                winners.append(o)
                continue
            launch = max(gate_time, start + threshold)
            others = [e for e in self.executors if e != o.executor_id]
            copy_exec = min(others, key=lambda e: (max(free_at[e], launch),
                                                   drng.uniform(self.cfg.seed, "spec", batch_id,
                                                                o.spec.slice.partition, e)))
            copy = self._execute(batch_id, WorkItem(o.spec.slice, copy_exec, "speculative", 1))
            copy_start = max(free_at[copy_exec], launch)
            copy.extra["start_ms"], copy.extra["finish_ms"] = copy_start, copy_start + copy.duration_ms
            free_at[copy_exec] = copy.extra["finish_ms"]
            attempts.append(copy)
            winners.append(copy if copy.extra["finish_ms"] < finish else o)
        phase_ms = max(w.extra["finish_ms"] for w in winners)
        return winners, attempts, phase_ms
