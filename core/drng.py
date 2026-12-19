"""Deterministic, order-independent randomness.

Every random decision in the testbed (which record an attack corrupts, whether a
task is attacked, which partition is sampled for verification) is derived from a
SHA-256 hash of an explicit key such as ``(seed, "vc", batch, partition, offset)``.

Why not a shared ``random.Random``? A sequential generator makes each decision
depend on how many decisions were drawn before it. Re-executions on verifier
executors, the SimEngine and the SparkEngine would then disagree. Keyed hashing
gives the same answer for the same key, in any process and in any order.
"""
from __future__ import annotations

import hashlib
import random
import struct

_TWO_POW_64 = float(2 ** 64)


def _digest(seed: int, keys: tuple) -> bytes:
    material = "|".join([str(int(seed))] + [str(k) for k in keys])
    return hashlib.sha256(material.encode("utf-8")).digest()


def uniform(seed: int, *keys) -> float:
    """Return a deterministic float in [0, 1) for ``(seed, *keys)``."""
    (value,) = struct.unpack(">Q", _digest(seed, keys)[:8])
    return value / _TWO_POW_64


def bernoulli(p: float, seed: int, *keys) -> bool:
    """Deterministic coin flip that is True with probability ``p``."""
    if p <= 0.0:
        return False
    if p >= 1.0:
        return True
    return uniform(seed, *keys) < p


def derived_rng(seed: int, *keys) -> random.Random:
    """A ``random.Random`` seeded from ``(seed, *keys)``, for bulk generation."""
    (value,) = struct.unpack(">Q", _digest(seed, keys)[:8])
    return random.Random(value)
