"""Fixed-point (centi-unit) arithmetic.

Sensor readings carry exactly two decimals, so they are represented as integers
in hundredths (``25.37 -> 2537``). Integer sums are exact and associative, so
honest executors produce bit-identical partial aggregates whatever the summation
order. That is the precondition for SHA-256 hash comparison between a primary
executor and its verifiers.
"""
from __future__ import annotations

SCALE = 100


def to_fixed(value: float) -> int:
    """Convert a two-decimal reading to centi-units.

    ``round`` on the scaled value absorbs binary representation error
    (``25.345 * 100 == 2534.4999...``); inputs are produced with two decimals.
    """
    return int(round(float(value) * SCALE))


def from_fixed(value: int) -> float:
    return value / SCALE


def fixed_mean(total: int, count: int) -> float:
    """Mean in natural units, rounded to two decimals (reporting only)."""
    if count <= 0:
        return 0.0
    return round(total / count / SCALE, 2)
