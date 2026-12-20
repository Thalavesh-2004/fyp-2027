"""Defence modes as one parametrised pipeline (fair comparison: same code path).

| mode                 | invariants | verification           | trust     | placement | quarantine |
|----------------------|------------|------------------------|-----------|-----------|------------|
| none                 | -          | -                      | -         | native    | -          |
| invariants_only      | yes        | only on invariant fail | -         | native    | -          |
| spark_speculation    | -          | - (speculative copies) | -         | native    | -          |
| full_replication     | -          | every partition, r-1   | -         | native    | -          |
| static_sampling      | -          | fixed p, k=1           | -         | native    | -          |
| trust_adaptive_ema   | yes        | tiered p_e, PI budget  | EMA       | S_e       | yes        |
| trust_adaptive_beta  | yes        | tiered p_e, PI budget  | Beta+λ    | S_e       | yes        |
| driver_verify        | yes        | as trust_adaptive, but the trusted driver re-executes |  cfg | S_e | yes |
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Optional

from core.config import DefenseSection


@dataclass(frozen=True)
class ModeSpec:
    name: str
    verify: str                 # none | invariants | static | full | adaptive
    invariants: bool
    trust_model: Optional[str]  # ema | beta | None
    adaptive_placement: bool
    quarantine: bool
    driver_only: bool
    speculation: bool

    @property
    def has_trust(self) -> bool:
        return self.trust_model is not None


def mode_spec(d: DefenseSection) -> ModeSpec:
    m = d.mode
    if m == "none":
        return ModeSpec(m, "none", False, None, False, False, False, False)
    if m == "invariants_only":
        return ModeSpec(m, "invariants", True, None, False, False, False, False)
    if m == "spark_speculation":
        return ModeSpec(m, "none", False, None, False, False, False, True)
    if m == "full_replication":
        return ModeSpec(m, "full", False, None, False, False, False, False)
    if m == "static_sampling":
        return ModeSpec(m, "static", False, None, False, False, False, False)
    if m == "trust_adaptive_ema":
        return ModeSpec(m, "adaptive", True, "ema", True, True, False, False)
    if m == "trust_adaptive_beta":
        return ModeSpec(m, "adaptive", True, "beta", True, True, False, False)
    if m == "driver_verify":
        return ModeSpec(m, "adaptive", True, d.trust_model, True, True, True, False)
    raise ValueError(f"unknown defence mode {m}")
