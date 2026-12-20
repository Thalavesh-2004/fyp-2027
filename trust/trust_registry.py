"""Algorithm 3: per-executor integrity trust T_e in [0, 1].

Trust moves only on *verification evidence* (pass or fail of a checked output,
an invariant violation, or a canary result). Unverified work tells us nothing
and leaves trust unchanged. Timeliness is tracked separately (D_e) and never
touches T_e.

* **EMA (asymmetric)**: ``T <- T + a (o - T)`` with ``a = alpha_pass`` on a
  pass and ``a = alpha_fail`` on a failure. Losing trust is fast, regaining it
  is slow.
* **Beta-Bernoulli with forgetting**: on each observation
  ``alpha <- lambda*alpha + w_pass*o`` and ``beta <- lambda*beta + w_fail*(1-o)``,
  with ``T = alpha / (alpha + beta)``. The forgetting factor ``lambda`` bounds
  the evidence mass (about ``w/(1-lambda)``), so a long-honest "sleeper" cannot
  bank unlimited credit, and ``w_fail > w_pass`` makes failures weigh more.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Dict, Iterable

from core.config import DefenseSection


@dataclass
class TrustState:
    trust: float
    alpha: float = 0.0
    beta: float = 0.0
    passes: int = 0
    failures: int = 0


class TrustRegistry:
    def __init__(self, executors: Iterable[str], model: str, d: DefenseSection):
        if model not in ("ema", "beta"):
            raise ValueError(f"unknown trust model {model}")
        self.model = model
        self.d = d
        self.state: Dict[str, TrustState] = {e: self._initial() for e in executors}

    def _initial(self) -> TrustState:
        if self.model == "ema":
            return TrustState(trust=self.d.init_trust)
        a, b = self.d.beta_prior_alpha, self.d.beta_prior_beta
        return TrustState(trust=a / (a + b), alpha=a, beta=b)

    def trust(self, executor_id: str) -> float:
        return self.state[executor_id].trust

    def observe(self, executor_id: str, passed: bool) -> float:
        s = self.state[executor_id]
        o = 1.0 if passed else 0.0
        if passed:
            s.passes += 1
        else:
            s.failures += 1
        if self.model == "ema":
            a = self.d.ema_alpha_pass if passed else self.d.ema_alpha_fail
            s.trust = s.trust + a * (o - s.trust)
        else:
            lam = self.d.beta_lambda
            s.alpha = lam * s.alpha + self.d.beta_w_pass * o
            s.beta = lam * s.beta + self.d.beta_w_fail * (1.0 - o)
            s.trust = s.alpha / (s.alpha + s.beta)
        s.trust = min(1.0, max(0.0, s.trust))
        return s.trust

    def snapshot(self) -> Dict[str, TrustState]:
        return {e: TrustState(**vars(s)) for e, s in self.state.items()}
