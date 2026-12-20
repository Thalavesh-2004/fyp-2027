"""Execution-backend contract between the control plane and an engine.

``verification.precommit.DefensePipeline`` drives one micro-batch through any
backend that implements this protocol. SimEngine (``engine.sim_backend``)
implements it with logical executors and a modeled clock. SparkEngine (Stage 2)
implements it with Spark jobs, REST-bound executor identities and measured time.

Phase timings are returned in milliseconds and tagged by the backend's
``timing_kind`` ('modeled' or 'measured').
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import List, Optional, Protocol, Sequence, Tuple

from core.config import DefenseSection
from core.events import Slice
from engine.task_fn import TaskOutput


@dataclass(frozen=True)
class WorkItem:
    slice: Slice
    executor_id: str      # requested executor (SimEngine honours it; Spark observes the actual one)
    role: str
    replica: int = 0


class ExecutionBackend(Protocol):
    timing_kind: str

    def run_primaries(self, batch_id: int, items: Sequence[WorkItem],
                      speculation: Optional[DefenseSection]) -> Tuple[List[TaskOutput], List[TaskOutput], float]:
        """Run the primary tasks. Returns ``(winning outputs, speculative attempts, phase_ms)``.

        A winning output's ``executor_id`` is the executor whose result Spark would use.
        """

    def run_tasks(self, batch_id: int, items: Sequence[WorkItem]) -> Tuple[List[TaskOutput], float]:
        """Re-execute slices (verifiers, canaries). Returns ``(outputs, phase_ms)``."""

    def driver_recompute(self, batch_id: int, s: Slice) -> Tuple[TaskOutput, float]:
        """Trusted re-execution on the driver from the offset log."""
