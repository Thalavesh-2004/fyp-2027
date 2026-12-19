"""When a Byzantine executor misbehaves, as a function of the micro-batch id.

* ``always``    : every batch from ``start``
* ``sleeper``   : honest until ``start``, then always (alias of always-from-start,
                  kept separate for readability of scenarios)
* ``on_off``    : from ``start``, ``on`` attacking batches then ``off`` honest ones
* ``transient`` : only batches in ``[start, end)``; models a fault that heals
"""
from __future__ import annotations

from core.config import ScheduleSection


def is_active(schedule: ScheduleSection, batch_id: int) -> bool:
    if batch_id < schedule.start:
        return False
    if schedule.type in ("always", "sleeper"):
        return True
    if schedule.type == "on_off":
        period = schedule.on + schedule.off
        return (batch_id - schedule.start) % period < schedule.on
    if schedule.type == "transient":
        return batch_id < schedule.end
    raise ValueError(f"unknown schedule type {schedule.type}")
