"""Algorithm 2: multi-verifier quorum decision with driver tie-break.

Pure decision logic. Running re-executions is the engine backend's job (SimEngine:
logical executors; SparkEngine: a verification Spark job whose votes are bound
to executors through the driver's status store).

Rules for one partition with primary hash ``h0`` and ``k`` requested verifiers:

1. Votes whose output fails the invariants are discarded, and their executor
   records a failure. Only *eligible* votes count: not the primary, not
   quarantined, from distinct executors. The first ``k`` eligible votes are used.
2. Fewer than ``k`` usable votes -> **driver fallback**: the trusted driver
   re-executes the slice and its result is authoritative.
3. ``k == 1``: the verifier agrees with the primary -> PASS. They disagree -> a
   1-vs-1 tie, which the **driver breaks**.
4. ``k >= 2``: all verifiers agree on ``h`` -> ``h`` is authoritative (PASS if
   ``h == h0``, otherwise FAIL and recover ``h``). Verifiers disagree among
   themselves -> **driver tie-break**.
5. If the primary already failed an invariant, the verdict is INVARIANT_FAIL
   and the quorum is used only to *recover* the correct value.

Every participant whose hash differs from the authoritative hash gets a
failure observation, verifiers included (a Byzantine verifier can lie too).
Everyone who matches gets a pass. Colluders who agree with each other and
form the whole quorum can win; that is the documented ``f < k`` boundary.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Callable, Dict, List, Optional, Sequence, Tuple

from core.partials import Partials

PASS = "PASS"
FAIL = "FAIL"
INVARIANT_FAIL = "INVARIANT_FAIL"


@dataclass(frozen=True)
class Vote:
    executor_id: str
    output_hash: str
    partials: Partials
    eligible: bool = True
    valid: bool = True          # passed invariants


@dataclass
class Decision:
    verdict: str
    authoritative_hash: str
    authoritative_partials: Partials
    driver_used: bool
    reason: str
    k_requested: int
    k_obtained: int
    observations: Dict[str, bool] = field(default_factory=dict)   # executor -> passed?
    counted: List[str] = field(default_factory=list)

    @property
    def recovered(self) -> bool:
        return self.verdict != PASS


DriverFn = Callable[[], Tuple[str, Partials]]


def decide(primary_executor: str, primary_hash: str, primary_partials: Partials, primary_valid: bool,
           votes: Sequence[Vote], k: int, driver: DriverFn) -> Decision:
    observations: Dict[str, bool] = {}
    usable: List[Vote] = []
    seen = {primary_executor}
    for v in votes:
        if not v.eligible or v.executor_id in seen:
            continue
        seen.add(v.executor_id)
        if not v.valid:
            observations[v.executor_id] = False
            continue
        if len(usable) < k:
            usable.append(v)

    driver_used = False
    if len(usable) < k:
        reason = "fallback"
        auth_hash, auth_partials = driver()
        driver_used = True
    else:
        hashes = {v.output_hash for v in usable}
        if len(hashes) == 1:
            h = usable[0].output_hash
            if k == 1 and h != primary_hash:
                reason = "tie_broken"
                auth_hash, auth_partials = driver()
                driver_used = True
            else:
                reason = "quorum"
                auth_hash, auth_partials = h, usable[0].partials
        else:
            reason = "tie_broken"
            auth_hash, auth_partials = driver()
            driver_used = True

    for v in usable:
        observations[v.executor_id] = v.output_hash == auth_hash
    primary_ok = primary_valid and primary_hash == auth_hash
    observations[primary_executor] = primary_ok
    if not primary_valid:
        verdict = INVARIANT_FAIL
        if primary_hash == auth_hash:  # cannot happen with honest arbitration; be explicit
            reason += "+invariant_override"
    else:
        verdict = PASS if primary_ok else FAIL
    return Decision(verdict, auth_hash, auth_partials if not primary_ok else primary_partials, driver_used,
                    reason, k, len(usable), observations, [v.executor_id for v in usable])


def driver_only(primary_executor: str, primary_hash: str, primary_partials: Partials, primary_valid: bool,
                driver: DriverFn) -> Decision:
    """The trusted driver alone re-executes (driver_verify mode; Warden-style single verifier)."""
    auth_hash, auth_partials = driver()
    ok = primary_valid and primary_hash == auth_hash
    verdict = PASS if ok else (INVARIANT_FAIL if not primary_valid else FAIL)
    return Decision(verdict, auth_hash, primary_partials if ok else auth_partials, True, "driver_only",
                    0, 0, {primary_executor: ok}, [])
