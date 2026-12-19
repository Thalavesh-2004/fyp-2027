"""Canonical encoding and SHA-256 digest of a task output.

The digest binds the result to its exact input provenance
``(batch_id, partition, offset_start, offset_end)``. A Byzantine executor
therefore cannot replay a correct result computed for a different slice. Partials
are exact integers in sorted sensor order, so honest executors always produce
identical bytes.
"""
from __future__ import annotations

import hashlib
import json
from typing import Mapping

from core.events import Slice
from core.partials import SensorPartial, partials_to_rows


def canonical_bytes(batch_id: int, s: Slice, partials: Mapping[str, SensorPartial]) -> bytes:
    payload = [int(batch_id), int(s.partition), int(s.offset_start), int(s.offset_end),
               partials_to_rows(partials)]
    return json.dumps(payload, separators=(",", ":"), ensure_ascii=True).encode("ascii")


def output_hash(batch_id: int, s: Slice, partials: Mapping[str, SensorPartial]) -> str:
    return hashlib.sha256(canonical_bytes(batch_id, s, partials)).hexdigest()
