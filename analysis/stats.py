"""Summary statistics for repeated runs: mean and a two-sided 95% Student-t interval.

With n seeds the interval is ``mean ± t(0.975, n-1) · s / sqrt(n)``. The t table
is built in so the analysis needs no SciPy. With n = 1 the half-width is
``None``: one run has no interval, and none is ever invented for it.
"""
from __future__ import annotations

import math
from dataclasses import dataclass
from typing import Iterable, Optional

# t_{0.975, df} for df = 1..30
_T975 = (12.706, 4.303, 3.182, 2.776, 2.571, 2.447, 2.365, 2.306, 2.262, 2.228,
         2.201, 2.179, 2.160, 2.145, 2.131, 2.120, 2.110, 2.101, 2.093, 2.086,
         2.080, 2.074, 2.069, 2.064, 2.060, 2.056, 2.052, 2.048, 2.045, 2.042)


def t975(df: int) -> float:
    if df < 1:
        raise ValueError("df must be >= 1")
    if df <= len(_T975):
        return _T975[df - 1]
    return 1.960 + 2.4 / df  # within 0.002 of the exact value for df > 30


@dataclass(frozen=True)
class Stat:
    mean: Optional[float]
    half: Optional[float]   # 95% CI half-width (None if n < 2)
    n: int                  # runs with a value
    sd: Optional[float]

    @property
    def lo(self) -> Optional[float]:
        return None if self.mean is None or self.half is None else self.mean - self.half

    @property
    def hi(self) -> Optional[float]:
        return None if self.mean is None or self.half is None else self.mean + self.half

    def fmt(self, digits: int = 3, pct: bool = False) -> str:
        if self.mean is None:
            return "n/a"
        k = 100.0 if pct else 1.0
        m = f"{self.mean * k:.{digits}f}"
        return m if self.half is None else f"{m} ± {self.half * k:.{digits}f}"


def mean_ci(values: Iterable[Optional[float]]) -> Stat:
    xs = [float(v) for v in values if v is not None and not (isinstance(v, float) and math.isnan(v))]
    n = len(xs)
    if n == 0:
        return Stat(None, None, 0, None)
    m = sum(xs) / n
    if n == 1:
        return Stat(m, None, 1, None)
    sd = math.sqrt(sum((x - m) ** 2 for x in xs) / (n - 1))
    return Stat(m, t975(n - 1) * sd / math.sqrt(n), n, sd)
