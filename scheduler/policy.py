"""Algorithm 4: trust tiers with hysteresis, quarantine and re-admission.

| tier       | trust T_e                | sampling p_e (before PI scaling) | verifiers k |
|------------|--------------------------|----------------------------------|-------------|
| HEALTHY    | >= t_healthy             | p_healthy                        | k_default   |
| DEGRADED   | >= t_degraded            | p_degraded                       | k_default   |
| SUSPECT    | >= t_suspect             | 1.0 (every output checked)       | k_suspect   |
| QUARANTINE | <  t_suspect             | no primary work; canaries only   | -           |

* **Demotion** happens as soon as trust crosses a threshold downwards.
* **Promotion** needs trust at least ``hysteresis`` above the threshold, so an
  executor near a boundary does not flap.
* **Leaving QUARANTINE** needs ``readmit_passes`` consecutive canary passes
  *and* trust back above ``t_suspect + hysteresis``. Re-admission is to
  SUSPECT (probation: every output verified) whatever the trust value.
* **EVICT** (optional, ``evict_after``): after that many consecutive batches in
  quarantine the executor is removed permanently. SimEngine does this
  logically; SparkEngine calls ``killExecutor`` on the evicted worker host
  (``scheduler.enforcement.SparkEnforcer``).
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Dict, Iterable, List, Optional, Tuple

from core.config import DefenseSection

HEALTHY, DEGRADED, SUSPECT, QUARANTINE, EVICTED = "HEALTHY", "DEGRADED", "SUSPECT", "QUARANTINE", "EVICTED"
ORDER = {HEALTHY: 0, DEGRADED: 1, SUSPECT: 2, QUARANTINE: 3, EVICTED: 4}


@dataclass
class TierState:
    tier: str = HEALTHY
    canary_streak: int = 0
    quarantined_for: int = 0


class TierPolicy:
    def __init__(self, executors: Iterable[str], d: DefenseSection, initial_trust: Dict[str, float]):
        self.d = d
        self.state: Dict[str, TierState] = {e: TierState(self.raw_tier(initial_trust[e])) for e in executors}

    # ------------------------------------------------------------------
    def raw_tier(self, t: float) -> str:
        d = self.d
        if t >= d.t_healthy:
            return HEALTHY
        if t >= d.t_degraded:
            return DEGRADED
        if t >= d.t_suspect:
            return SUSPECT
        return QUARANTINE

    def _threshold(self, tier: str) -> float:
        return {HEALTHY: self.d.t_healthy, DEGRADED: self.d.t_degraded, SUSPECT: self.d.t_suspect}[tier]

    def tier(self, executor_id: str) -> str:
        return self.state[executor_id].tier

    def sampling_p(self, executor_id: str, budget_scale: float = 1.0) -> float:
        tier = self.tier(executor_id)
        if tier == HEALTHY:
            return min(1.0, self.d.p_healthy * budget_scale)
        if tier == DEGRADED:
            return min(1.0, self.d.p_degraded * budget_scale)
        return 1.0  # SUSPECT is always verified; quarantined/evicted never runs primaries normally

    def k(self, executor_id: str) -> int:
        return self.d.k_default if self.tier(executor_id) in (HEALTHY, DEGRADED) else self.d.k_suspect

    def can_run_primary(self, executor_id: str) -> bool:
        return self.tier(executor_id) in (HEALTHY, DEGRADED, SUSPECT)

    def can_verify(self, executor_id: str) -> bool:
        return self.can_run_primary(executor_id)

    def needs_canary(self, executor_id: str, batch_id: int) -> bool:
        return self.tier(executor_id) == QUARANTINE and batch_id % self.d.canary_every == 0

    # ------------------------------------------------------------------
    def update(self, executor_id: str, trust: float, canary_result: Optional[bool]
               ) -> List[Tuple[str, str]]:
        """Apply end-of-batch evidence. Returns scheduler events ``(action, reason)``."""
        s = self.state[executor_id]
        events: List[Tuple[str, str]] = []
        if s.tier == EVICTED:
            return events
        if s.tier == QUARANTINE:
            s.quarantined_for += 1
            if canary_result is not None:
                s.canary_streak = s.canary_streak + 1 if canary_result else 0
            if (s.canary_streak >= self.d.readmit_passes
                    and trust >= self.d.t_suspect + self.d.hysteresis):
                s.tier, s.canary_streak, s.quarantined_for = SUSPECT, 0, 0
                events.append(("READMIT", f"{self.d.readmit_passes} canary passes, T={trust:.3f}"))
            elif self.d.evict_after is not None and s.quarantined_for >= self.d.evict_after:
                s.tier = EVICTED
                events.append(("EVICT", f"quarantined for {s.quarantined_for} batches"))
            return events

        raw = self.raw_tier(trust)
        if ORDER[raw] > ORDER[s.tier]:                     # demotion: immediate
            s.tier = raw
            if raw == QUARANTINE:
                s.canary_streak, s.quarantined_for = 0, 0
                events.append(("QUARANTINE", f"T={trust:.3f} < {self.d.t_suspect}"))
            else:
                events.append(("DEMOTE", f"-> {raw}, T={trust:.3f}"))
        elif ORDER[raw] < ORDER[s.tier]:                   # promotion: with hysteresis, one step at a time
            target = {DEGRADED: HEALTHY, SUSPECT: DEGRADED}[s.tier]
            if trust >= self._threshold(target) + self.d.hysteresis:
                s.tier = target
                events.append(("PROMOTE", f"-> {target}, T={trust:.3f}"))
        return events
