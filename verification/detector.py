"""Algorithm 1: what to verify in a batch, and per-executor latency drift.

Three signals, cheapest first:

1. **Invariants** (``verification.invariants``): free; a failure proves corruption.
2. **Sampling**: partition ``p`` of batch ``b`` is re-executed with probability
   ``p_e`` (from the policy tier of its primary executor, scaled by the PI
   budget controller). The coin is keyed ``(seed, "sample", b, p)``, so it is
   reproducible. In a deployment the seed is a driver secret, so executors
   cannot predict which partitions get checked.
3. **Latency drift** (timeliness, *not* integrity): durations are measured by
   the trusted driver (SimEngine: the modeled clock; Spark: the REST status store).
   A task is LATE if its robust z-score against the batch's peer median exceeds
   ``latency_z`` and it is at least ``latency_min_excess_ms`` slower. Comparing
   against peers means a cluster-wide slowdown penalises no one.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Dict, List, Sequence

from core import drng
from core.config import DefenseSection

MAD_SCALE = 1.4826  # MAD -> sigma for a normal distribution


def _median(xs: Sequence[float]) -> float:
    s = sorted(xs)
    n = len(s)
    if n == 0:
        return 0.0
    mid = n // 2
    return float(s[mid]) if n % 2 else (s[mid - 1] + s[mid]) / 2.0


@dataclass(frozen=True)
class TimingVerdict:
    z: float
    late: bool


def latency_verdicts(durations: Sequence[float], d: DefenseSection) -> List[TimingVerdict]:
    """Robust z-score of each task duration against its batch peers."""
    if not durations:
        return []
    med = _median(durations)
    mad = _median([abs(x - med) for x in durations])
    # floor the scale so identical durations (MAD = 0) do not make tiny jitter "infinitely" late
    scale = max(MAD_SCALE * mad, 0.05 * med, 1.0)
    out = []
    for x in durations:
        z = (x - med) / scale
        out.append(TimingVerdict(z=z, late=z > d.latency_z and (x - med) >= d.latency_min_excess_ms))
    return out


def sampled(p: float, seed: int, batch_id: int, partition: int) -> bool:
    return drng.bernoulli(p, seed, "sample", batch_id, partition)


class TimelinessTracker:
    """Per-executor timeliness drift D_e in [0, 1]: an EMA of the LATE indicator."""

    def __init__(self, executors: Sequence[str], beta: float):
        self.beta = beta
        self.d: Dict[str, float] = {e: 0.0 for e in executors}
        self.last_z: Dict[str, float] = {e: 0.0 for e in executors}

    def observe(self, executor_id: str, verdict: TimingVerdict) -> None:
        self.d[executor_id] = (1 - self.beta) * self.d[executor_id] + self.beta * (1.0 if verdict.late else 0.0)
        self.last_z[executor_id] = verdict.z

    def idle(self, executor_id: str) -> None:
        """No primary this batch: decay slowly, so a demotion expires and the executor is retried."""
        self.d[executor_id] *= (1 - self.beta / 4)
