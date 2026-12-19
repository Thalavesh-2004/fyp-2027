"""In-memory partitioned, offset-addressed log with Kafka semantics.

SimEngine reads its input from this log exactly the way SparkEngine reads
Kafka: by ``(partition, offset_start, offset_end)``. Verifiers re-read the same
slice from the log, never from a primary executor's output, which mirrors the
"re-read from Kafka (trusted base)" rule in cluster mode.
"""
from __future__ import annotations

from typing import Dict, List, Sequence

from core.config import WorkloadSection
from core.events import Record, Slice


class EventLog:
    def __init__(self, events: Sequence[Record], partitions: int):
        self.partitions = partitions
        self._data: Dict[int, List[Record]] = {p: [] for p in range(partitions)}
        for rec in events:
            self._data[rec.partition].append(rec)
        for p, recs in self._data.items():
            for expected, rec in enumerate(recs):
                if rec.offset != expected:
                    raise ValueError(f"partition {p}: non-contiguous offsets at {expected}")

    def end_offset(self, partition: int) -> int:
        return len(self._data[partition])

    def read(self, s: Slice) -> List[Record]:
        if not 0 <= s.offset_start <= s.offset_end <= self.end_offset(s.partition):
            raise IndexError(f"slice {s} outside partition bounds")
        return self._data[s.partition][s.offset_start:s.offset_end]


def batch_slices(workload: WorkloadSection, batch_id: int) -> List[Slice]:
    """Offset slices of micro-batch ``batch_id`` (0-based), one per partition.

    Matches Spark's Kafka source with ``maxOffsetsPerTrigger = events_per_batch``
    on a pre-loaded topic with equal backlog per partition.
    """
    per_partition = workload.events_per_batch // workload.partitions
    start = batch_id * per_partition
    return [Slice(p, start, start + per_partition) for p in range(workload.partitions)]
