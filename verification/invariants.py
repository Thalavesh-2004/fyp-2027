"""Free, deterministic invariant checks on a task output (first line of Algorithm 1).

They need no re-execution and use only trusted metadata:

* **completeness**: the total count must equal the Kafka offset-range size
  (``offset_end - offset_start``). This catches any DROP_COMPUTATION.
* **internal consistency** per sensor: ``count > 0``, ``min <= max``,
  ``min*count <= sum <= max*count`` (mean inside [min, max]),
  ``count*sumsq >= sum^2`` (non-negative variance, Cauchy-Schwarz),
  ``sumsq <= count*max(|min|,|max|)^2``.
* **physical domain**: min and max inside the workload's sensor range.

A violation *proves* the output is wrong. Passing proves nothing: stealthy
in-range attacks pass by design, which is why sampled re-execution exists.
"""
from __future__ import annotations

from typing import List, Mapping

from core.config import WorkloadSection
from core.events import Slice
from core.fixedpoint import to_fixed
from core.partials import SensorPartial


def check(partials: Mapping[str, SensorPartial], s: Slice, workload: WorkloadSection) -> List[str]:
    violations: List[str] = []
    total = sum(p.count for p in partials.values())
    if total != s.size:
        violations.append(f"count {total} != offset range {s.size}")
    t_lo, t_hi = to_fixed(workload.temp_min), to_fixed(workload.temp_max)
    h_lo, h_hi = to_fixed(workload.humidity_min), to_fixed(workload.humidity_max)
    for sid in sorted(partials):
        p = partials[sid]
        if p.count <= 0:
            violations.append(f"{sid}: count {p.count}")
            continue
        for name, lo_, hi_, s_, mn, mx, sq in (
                ("t", t_lo, t_hi, p.t_sum, p.t_min, p.t_max, p.t_sumsq),
                ("h", h_lo, h_hi, p.h_sum, p.h_min, p.h_max, p.h_sumsq)):
            if mn > mx:
                violations.append(f"{sid}.{name}: min > max")
            if not (mn * p.count <= s_ <= mx * p.count):
                violations.append(f"{sid}.{name}: mean outside [min, max]")
            if p.count * sq < s_ * s_:
                violations.append(f"{sid}.{name}: negative variance")
            if sq > p.count * max(abs(mn), abs(mx)) ** 2:
                violations.append(f"{sid}.{name}: sumsq too large")
            if mn < lo_ or mx > hi_:
                violations.append(f"{sid}.{name}: outside physical range")
    return violations
