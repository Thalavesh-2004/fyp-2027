"""Algorithm 5: trust-aware primary placement and verifier selection.

Priority score of executor e when placing a partition:

    S_e = w_trust*T_e + w_load*(1 - L_e) - w_drift*D_e + w_fair*F_e

* T_e: integrity trust (Algorithm 3)
* L_e: load, the fraction of this batch's per-executor capacity
  (ceil(P / eligible)) already given to e
* D_e: timeliness drift (an EMA of LATE tasks, separate from trust)
* F_e: anti-starvation; ``min(1, batches since e last ran a primary / window)``

Eligibility comes first: QUARANTINE and EVICTED executors never get primaries,
and executors whose D_e is above ``timeliness_demote`` are skipped while
others are available. If nobody is eligible, the least-bad executors are used
and the pipeline verifies every such output.

**Scope (honesty note):** in SimEngine this *is* the placement. On a real Spark
cluster PySpark cannot choose the executor for a task, because the JVM
``TaskSchedulerImpl`` does that. SparkEngine therefore enforces this policy by
observing placement, verifying according to tier, and quarantining or evicting
(see ``scheduler.enforcement``). It never claims to replace Spark's scheduler.

``native_placement`` models Spark's default (locality-free, round-robin over
time): partition p of batch b runs on ``executors[(p + b) % N]``.
"""
from __future__ import annotations

import math
from typing import Callable, Dict, List, Sequence, Tuple

from core import drng
from core.config import DefenseSection
from core.events import Slice


def native_placement(executors: Sequence[str], batch_id: int, slices: Sequence[Slice]) -> List[Tuple[Slice, str]]:
    return [(s, executors[(s.partition + batch_id) % len(executors)]) for s in slices]


class AdaptiveScheduler:
    def __init__(self, executors: Sequence[str], d: DefenseSection, seed: int):
        self.executors = list(executors)
        self.d = d
        self.seed = seed
        self.last_primary: Dict[str, int] = {e: -1 for e in self.executors}

    def fairness(self, executor_id: str, batch_id: int) -> float:
        last = self.last_primary[executor_id]
        if last < 0:
            return 1.0
        return min(1.0, (batch_id - last) / self.d.fairness_window)

    def score(self, trust: float, load: float, drift: float, fair: float) -> float:
        d = self.d
        return d.w_trust * trust + d.w_load * (1.0 - load) - d.w_drift * drift + d.w_fair * fair

    def assign_primaries(self, batch_id: int, slices: Sequence[Slice],
                         trust: Callable[[str], float], drift: Callable[[str], float],
                         can_run: Callable[[str], bool], usable: Callable[[str], bool]
                         ) -> Tuple[List[Tuple[Slice, str]], Dict[str, float]]:
        """Greedy max-S_e placement. Returns the assignment and each executor's S_e at batch start."""
        live = [e for e in self.executors if usable(e)]
        if not live:
            raise RuntimeError("no usable executors left (all evicted)")
        eligible = [e for e in live if can_run(e) and drift(e) < self.d.timeliness_demote]
        if not eligible:
            eligible = [e for e in live if can_run(e)]
        if not eligible:  # everyone quarantined: fall back to the most trusted; outputs get verified
            best = max(trust(e) for e in live)
            eligible = [e for e in live if trust(e) == best]

        cap = math.ceil(len(slices) / len(eligible))
        assigned: Dict[str, int] = {e: 0 for e in eligible}
        start_scores = {e: self.score(trust(e), 0.0, drift(e), self.fairness(e, batch_id)) for e in self.executors}

        n = len(slices)
        order = [slices[(i + batch_id) % n] for i in range(n)] if n else []
        placement: Dict[int, str] = {}
        for s in order:
            def key(e: str):
                load = assigned[e] / cap
                return (self.score(trust(e), load, drift(e), self.fairness(e, batch_id)),
                        drng.uniform(self.seed, "assign", batch_id, s.partition, e))
            candidates = [e for e in eligible if assigned[e] < cap] or eligible
            chosen = max(candidates, key=key)
            assigned[chosen] += 1
            placement[s.partition] = chosen
        for e, count in assigned.items():
            if count:
                self.last_primary[e] = batch_id
        return [(s, placement[s.partition]) for s in slices], start_scores

    def select_verifiers(self, batch_id: int, s: Slice, k: int, exclude: Sequence[str],
                         can_verify: Callable[[str], bool], trust: Callable[[str], float],
                         verify_load: Dict[str, int], trust_aware: bool,
                         drift: Callable[[str], float] = lambda e: 0.0) -> List[str]:
        """Pick up to k verifiers: eligible, not the primary, spread over executors.

        Trust-aware modes rank by ``T_e - w_load * load - w_drift * D_e`` (a slow
        verifier would stall the pre-commit). Baselines rank by load, then a keyed
        random tie-break (no trust information).
        """
        candidates = [e for e in self.executors if e not in exclude and can_verify(e)]

        def key(e: str):
            jitter = drng.uniform(self.seed, "verifier", batch_id, s.partition, e)
            if trust_aware:
                return (-(trust(e) - self.d.w_load * verify_load.get(e, 0) - self.d.w_drift * drift(e)), jitter)
            return (verify_load.get(e, 0), jitter)

        chosen = sorted(candidates, key=key)[:k]
        for e in chosen:
            verify_load[e] = verify_load.get(e, 0) + 1
        return chosen
