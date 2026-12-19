"""The per-partition task: the code a (possibly Byzantine) executor runs.

The same function runs inside SimEngine's logical executors and inside Spark
``mapPartitions`` on real executors. It reads one offset slice, applies the
executor-scoped fault model, and emits fixed-point per-sensor partials.

Injector labels (``attack_active``, ``records_modified``…) are testbed
bookkeeping for analysis only. No defence ever reads them: detection must come
from the verification layer, and correctness is judged by ``ground_truth``.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Callable, Dict, Iterable, Optional

from attacks.model import AttackModel, TaskContext
from core.events import Record, Slice
from core.fixedpoint import to_fixed
from core.partials import Partials, SensorPartial, add_reading

ROLE_PRIMARY = "primary"
ROLE_VERIFIER = "verifier"
ROLE_CANARY = "canary"


@dataclass(frozen=True)
class TaskSpec:
    batch_id: int
    slice: Slice
    role: str = ROLE_PRIMARY
    replica: int = 0


@dataclass
class TaskOutput:
    spec: TaskSpec
    executor_id: str
    partials: Partials
    input_count: int
    processed_count: int
    # --- injector labels (analysis only) ---
    attack_active: bool = False
    attack_type: str = "NONE"
    records_modified: int = 0
    records_dropped: int = 0
    partials_forged: int = 0
    injected_delay_ms: int = 0
    # --- filled in by the engine ---
    duration_ms: float = 0.0
    extra: Dict = field(default_factory=dict)


def execute_task(spec: TaskSpec, records: Iterable[Record], executor_id: str,
                 attack: Optional[AttackModel] = None,
                 sleep: Optional[Callable[[float], None]] = None) -> TaskOutput:
    ctx = TaskContext(executor_id, spec.batch_id, spec.slice.partition)
    attacked = attack is not None and attack.task_attacked(ctx)

    partials: Partials = {}
    input_count = processed = modified = dropped = 0
    for rec in records:
        input_count += 1
        temp_c, hum_c = to_fixed(rec.temperature), to_fixed(rec.humidity)
        if attacked:
            outcome = attack.apply_record(ctx, rec.offset, temp_c, hum_c)
            if outcome is None:
                dropped += 1
                continue
            temp_c, hum_c, was_modified = outcome
            modified += int(was_modified)
        add_reading(partials, rec.sensor_id, temp_c, hum_c)
        processed += 1

    forged = attack.apply_aggregate(ctx, partials) if attacked else 0

    delay = attack.delay_ms() if attacked else 0
    if delay and sleep is not None:
        sleep(delay / 1000.0)  # real executors really stall; SimEngine uses its virtual clock

    return TaskOutput(
        spec=spec,
        executor_id=executor_id,
        partials=dict(sorted(partials.items())),
        input_count=input_count,
        processed_count=processed,
        attack_active=attacked,
        attack_type=attack.type if attacked else "NONE",
        records_modified=modified,
        records_dropped=dropped,
        partials_forged=forged,
        injected_delay_ms=delay,
    )
