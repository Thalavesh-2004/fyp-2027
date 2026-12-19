"""Deterministic synthetic IoT workload.

Readings are Uniform(temp_min, temp_max) and Uniform(humidity_min, humidity_max),
rounded to two decimals, from ``random.Random(seed)``. Sensor ids are
``S001..S00n``. Event time is synthetic (fixed epoch + i / events_per_second), so
runs are reproducible byte for byte.

Events are laid out round-robin over the Kafka partitions (event i goes to
partition ``i % P`` at offset ``i // P``). Every partition therefore carries every
sensor, and every batch slice has the same size, which keeps per-executor latency
comparable across partitions.
"""
from __future__ import annotations

import random
from typing import List

from core.config import WorkloadSection
from core.events import Record

EPOCH_MS = 1_767_225_600_000  # 2026-01-01T00:00:00Z


def sensor_ids(count: int) -> List[str]:
    return [f"S{i + 1:03d}" for i in range(count)]


def generate_events(workload: WorkloadSection, seed: int) -> List[Record]:
    rng = random.Random(seed)
    sensors = sensor_ids(workload.sensor_count)
    interval_ms = 1000.0 / workload.events_per_second if workload.events_per_second > 0 else 0.0
    partitions = workload.partitions
    events: List[Record] = []
    for i in range(workload.total_events):
        sensor = rng.choice(sensors)
        temp = round(rng.uniform(workload.temp_min, workload.temp_max), 2)
        hum = round(rng.uniform(workload.humidity_min, workload.humidity_max), 2)
        events.append(Record(
            partition=i % partitions,
            offset=i // partitions,
            event_id=i + 1,
            event_time_ms=EPOCH_MS + int(i * interval_ms),
            sensor_id=sensor,
            temperature=temp,
            humidity=hum,
        ))
    return events
