"""Executor-scoped Byzantine fault model.

A fault is injected only when the task runs on an executor listed in
``attack.byzantine_executors``, the schedule is active for the batch, and the
task-level coin flip succeeds. Every coin flip is keyed by
``(seed, kind, owner, batch, partition, offset|sensor)``:

* **independent** faults use the executor name as ``owner``, so two faulty
  executors corrupt the same slice differently (their wrong answers disagree);
* **colluding** executors share ``owner = "collusion"``, so they produce
  bit-identical wrong outputs for the same slice (the quorum boundary case).

Attack types and where they act:

* ``VALUE_CORRUPTION``  record level: shifts ``target_field`` by ``magnitude``
* ``DROP_COMPUTATION``  record level: silently skips records
* ``WRONG_AGGREGATION`` aggregate level only: shifts a sensor partial's sum
  (raw records are never touched)
* ``DELAY``             task level: a fixed delay once per attacked task; output stays correct

``stealthy`` variants keep every value inside the workload's physical range,
so the free invariant checks cannot catch them and re-execution is required.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Dict, Optional, Tuple

from attacks.schedules import is_active
from core import drng
from core.config import AttackSection, WorkloadSection
from core.fixedpoint import to_fixed
from core.partials import SensorPartial


@dataclass(frozen=True)
class TaskContext:
    executor_id: str
    batch_id: int
    partition: int


class AttackModel:
    def __init__(self, cfg: AttackSection, workload: WorkloadSection, seed: int):
        self.cfg = cfg
        self.seed = seed
        self.type = cfg.type if cfg.active else "NONE"
        self.byzantine = frozenset(cfg.byzantine_executors) if cfg.active else frozenset()
        self.stealthy = cfg.variant == "stealthy"
        self.magnitude_c = to_fixed(cfg.effective_magnitude())
        if cfg.target_field == "temperature":
            self.lo_c, self.hi_c = to_fixed(workload.temp_min), to_fixed(workload.temp_max)
        else:
            self.lo_c, self.hi_c = to_fixed(workload.humidity_min), to_fixed(workload.humidity_max)

    # ------------------------------------------------------------------
    def _owner(self, executor_id: str) -> str:
        return "collusion" if self.cfg.coordination == "collude" else executor_id

    def is_byzantine(self, executor_id: str) -> bool:
        return executor_id in self.byzantine

    def task_attacked(self, ctx: TaskContext) -> bool:
        if self.type == "NONE" or ctx.executor_id not in self.byzantine:
            return False
        if not is_active(self.cfg.schedule, ctx.batch_id):
            return False
        return drng.bernoulli(self.cfg.task_probability, self.seed, "task",
                              self._owner(ctx.executor_id), ctx.batch_id, ctx.partition)

    # ---- record level ---------------------------------------------------
    def _shift_in_range(self, value_c: int, delta_c: int) -> int:
        shifted = value_c + delta_c
        if self.stealthy and shifted > self.hi_c:
            shifted = value_c - delta_c
        if self.stealthy and shifted < self.lo_c:
            shifted = value_c  # cannot stay in range; leave untouched
        return shifted

    def apply_record(self, ctx: TaskContext, offset: int, temp_c: int, hum_c: int
                     ) -> Optional[Tuple[int, int, bool]]:
        """Return ``(temp_c, hum_c, modified)``, or ``None`` if the record is dropped.

        Call only for tasks where ``task_attacked`` is True.
        """
        owner = self._owner(ctx.executor_id)
        if self.type == "VALUE_CORRUPTION":
            if drng.bernoulli(self.cfg.intensity, self.seed, "vc", owner, ctx.batch_id, ctx.partition, offset):
                if self.cfg.target_field == "temperature":
                    new = self._shift_in_range(temp_c, self.magnitude_c)
                    return new, hum_c, new != temp_c
                new = self._shift_in_range(hum_c, self.magnitude_c)
                return temp_c, new, new != hum_c
        elif self.type == "DROP_COMPUTATION":
            if drng.bernoulli(self.cfg.intensity, self.seed, "drop", owner, ctx.batch_id, ctx.partition, offset):
                return None
        return temp_c, hum_c, False

    # ---- aggregate level ------------------------------------------------
    def apply_aggregate(self, ctx: TaskContext, partials: Dict[str, SensorPartial]) -> int:
        """Mutate ``partials`` in place for WRONG_AGGREGATION. Returns #partials changed."""
        if self.type != "WRONG_AGGREGATION":
            return 0
        owner = self._owner(ctx.executor_id)
        changed = 0
        for sensor_id in sorted(partials):
            if not drng.bernoulli(self.cfg.intensity, self.seed, "wa", owner,
                                  ctx.batch_id, ctx.partition, sensor_id):
                continue
            p = partials[sensor_id]
            delta = self.magnitude_c
            if self.stealthy:
                # keep the forged mean inside [min, max] of the partial and the physical range
                mean_c = p.t_sum / p.count
                if mean_c + delta > min(p.t_max, self.hi_c):
                    delta = -delta
                if not (max(p.t_min, self.lo_c) <= mean_c + delta <= min(p.t_max, self.hi_c)):
                    continue
            partials[sensor_id] = p.replace(t_sum=p.t_sum + delta * p.count)
            changed += 1
        return changed

    # ---- task level -----------------------------------------------------
    def delay_ms(self) -> int:
        return self.cfg.delay_ms if self.type == "DELAY" else 0
