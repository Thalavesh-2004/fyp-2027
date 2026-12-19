"""Event and offset-slice types.

``Record`` is one sensor reading together with its Kafka provenance
``(partition, offset)``. ``Slice`` names an exact input range
``(partition, offset_start, offset_end)`` (end exclusive): the unit a primary task
processes and a verifier re-reads.
"""
from __future__ import annotations

import json
from typing import Any, Dict, NamedTuple


class Record(NamedTuple):
    partition: int
    offset: int
    event_id: int
    event_time_ms: int
    sensor_id: str
    temperature: float
    humidity: float

    def to_message(self) -> Dict[str, Any]:
        """Kafka message value (provenance lives in Kafka metadata, not the payload)."""
        return {
            "event_id": self.event_id,
            "event_time_ms": self.event_time_ms,
            "sensor_id": self.sensor_id,
            "temperature": self.temperature,
            "humidity": self.humidity,
        }

    @staticmethod
    def from_message(partition: int, offset: int, value) -> "Record":
        if isinstance(value, (bytes, bytearray)):
            value = value.decode("utf-8")
        if isinstance(value, str):
            value = json.loads(value)
        return Record(int(partition), int(offset), int(value["event_id"]), int(value["event_time_ms"]),
                      str(value["sensor_id"]), float(value["temperature"]), float(value["humidity"]))


class Slice(NamedTuple):
    partition: int
    offset_start: int
    offset_end: int  # exclusive

    @property
    def size(self) -> int:
        return self.offset_end - self.offset_start
