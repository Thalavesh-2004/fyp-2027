"""Discrete PI controller for the verification overhead budget (D9).

This answers the panel's control-theory query with a real feedback loop:

* **setpoint** r: target *discretionary* overhead, the fraction of a batch's
  records re-executed because of sampling (``pi_setpoint``, default 10 %)
* **measurement** y_b: the sampled-verification overhead actually spent in batch b
  (verifier re-executions plus any driver tie-breaks for sampled partitions)
* **error** e_b = r - y_b
* **control output** u_b = clamp(1 + Kp*e_b + Ki*sum(e), u_min, u_max). It
  scales the sampling probability of HEALTHY and DEGRADED executors in the
  next batch.

Trust decides *where* the budget goes. The controller decides *how much* is
spent on routine sampling. Mandatory work is outside the loop and never
throttled: SUSPECT checks, recovery after invariant failures, and canaries for
quarantined executors. During an attack, honest executors therefore keep their
sampling rate. Total overhead (mandatory plus discretionary) is reported
separately as ``reexec_fraction``.

Anti-windup is integrator clamping: the integral is bounded so that the output
just reaches u_min or u_max, so it never winds up beyond saturation.
"""
from __future__ import annotations

from dataclasses import dataclass


@dataclass
class PIStep:
    setpoint: float
    measured: float
    error: float
    integral: float
    output_scale: float


class PIController:
    def __init__(self, setpoint: float, kp: float, ki: float, u_min: float, u_max: float):
        self.setpoint, self.kp, self.ki = setpoint, kp, ki
        self.u_min, self.u_max = u_min, u_max
        self.integral = 0.0
        self.u = 1.0

    def step(self, measured: float) -> PIStep:
        e = self.setpoint - measured
        self.integral += e
        if self.ki > 0:
            # integrator clamping: keep the integral exactly where the output saturates
            hi = (self.u_max - 1.0 - self.kp * e) / self.ki
            lo = (self.u_min - 1.0 - self.kp * e) / self.ki
            self.integral = min(max(self.integral, lo), hi)
        raw = 1.0 + self.kp * e + self.ki * self.integral
        self.u = min(self.u_max, max(self.u_min, raw))
        return PIStep(self.setpoint, measured, e, self.integral, self.u)
