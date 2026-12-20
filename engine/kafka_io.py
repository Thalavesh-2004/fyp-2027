"""Offset-addressed Kafka reads: the cluster-mode twin of ``EventLog.read``.

Executors (primaries, verifiers, canaries) and the driver (tie-break / fallback)
all read their input as a ``Slice`` ``(partition, offset_start, offset_end)``
straight from Kafka, the trusted base, never from another executor's output.

One consumer is cached per process and per bootstrap server. Spark reuses
Python workers, so the TCP connection and metadata fetch are paid once per
worker rather than once per task. That keeps the timing noise that latency
drift detection sees small.
"""
from __future__ import annotations

import os
import time
from typing import Dict, List

from core.events import Record, Slice

_CONSUMERS: Dict[str, object] = {}


def _consumer(bootstrap: str):
    c = _CONSUMERS.get(bootstrap)
    if c is None:
        from kafka import KafkaConsumer

        c = KafkaConsumer(bootstrap_servers=bootstrap, group_id=None, enable_auto_commit=False,
                          auto_offset_reset="none", client_id=f"fyp-slice-reader-{os.getpid()}")
        _CONSUMERS[bootstrap] = c
    return c


def _drop(bootstrap: str) -> None:
    c = _CONSUMERS.pop(bootstrap, None)
    if c is not None:
        try:
            c.close()
        except Exception:  # pragma: no cover - best effort
            pass


def read_slice(bootstrap: str, topic: str, s: Slice, timeout_ms: int = 10_000) -> List[Record]:
    """Exactly the records at offsets ``[offset_start, offset_end)`` of ``s.partition``.

    Raises ``TimeoutError`` if the slice cannot be read completely in time, and
    ``ValueError`` if offsets are not contiguous (data loss or compaction).
    """
    if s.size <= 0:
        return []
    for attempt in (0, 1):
        try:
            return _read(_consumer(bootstrap), topic, s, timeout_ms)
        except (TimeoutError, ValueError):
            raise
        except Exception:
            _drop(bootstrap)  # broken connection: rebuild the consumer once
            if attempt:
                raise
    raise AssertionError("unreachable")


def _read(consumer, topic: str, s: Slice, timeout_ms: int) -> List[Record]:
    from kafka import TopicPartition

    tp = TopicPartition(topic, s.partition)
    consumer.assign([tp])
    consumer.seek(tp, s.offset_start)
    out: List[Record] = []
    deadline = time.monotonic() + timeout_ms / 1000.0
    while len(out) < s.size:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError(f"read {len(out)}/{s.size} records of {topic}:{s}")
        polled = consumer.poll(timeout_ms=int(min(remaining, 1.0) * 1000) or 1, max_records=s.size - len(out))
        for msg in polled.get(tp, []):
            if msg.offset >= s.offset_end:
                break
            expected = s.offset_start + len(out)
            if msg.offset != expected:
                raise ValueError(f"{topic}:{s.partition} expected offset {expected}, got {msg.offset}")
            out.append(Record.from_message(msg.partition, msg.offset, msg.value))
    return out
