"""Mergeable per-sensor partial aggregates (the unit of verification).

A task over one Kafka offset slice emits, for every sensor seen in the slice, a
``SensorPartial`` of exact integer statistics for temperature and humidity:
``count``, ``sum``, ``min``, ``max`` and ``sumsq`` (centi-units; sumsq in
centi-units squared). Partials are associative and commutative under ``merge``,
so the trusted driver can combine verified partition partials into batch,
window or run-level results without trusting executor-side state.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Dict, Iterable, List, Mapping, Tuple

from core.fixedpoint import fixed_mean

FIELDS = ("count", "t_sum", "t_min", "t_max", "t_sumsq", "h_sum", "h_min", "h_max", "h_sumsq")


@dataclass(frozen=True)
class SensorPartial:
    sensor_id: str
    count: int
    t_sum: int
    t_min: int
    t_max: int
    t_sumsq: int
    h_sum: int
    h_min: int
    h_max: int
    h_sumsq: int

    @staticmethod
    def of(sensor_id: str, temp_c: int, hum_c: int) -> "SensorPartial":
        return SensorPartial(sensor_id, 1, temp_c, temp_c, temp_c, temp_c * temp_c,
                             hum_c, hum_c, hum_c, hum_c * hum_c)

    def merge(self, other: "SensorPartial") -> "SensorPartial":
        if other.sensor_id != self.sensor_id:
            raise ValueError(f"cannot merge {self.sensor_id} with {other.sensor_id}")
        return SensorPartial(
            self.sensor_id,
            self.count + other.count,
            self.t_sum + other.t_sum,
            min(self.t_min, other.t_min),
            max(self.t_max, other.t_max),
            self.t_sumsq + other.t_sumsq,
            self.h_sum + other.h_sum,
            min(self.h_min, other.h_min),
            max(self.h_max, other.h_max),
            self.h_sumsq + other.h_sumsq,
        )

    def replace(self, **changes) -> "SensorPartial":
        values = self.to_dict()
        values.update(changes)
        return SensorPartial(**values)

    # ---- reporting helpers (natural units) ----
    @property
    def avg_temperature(self) -> float:
        return fixed_mean(self.t_sum, self.count)

    @property
    def avg_humidity(self) -> float:
        return fixed_mean(self.h_sum, self.count)

    # ---- transport ----
    def to_tuple(self) -> Tuple:
        return (self.sensor_id,) + tuple(getattr(self, f) for f in FIELDS)

    @staticmethod
    def from_tuple(values: Iterable) -> "SensorPartial":
        values = list(values)
        return SensorPartial(str(values[0]), *[int(v) for v in values[1:]])

    def to_dict(self) -> Dict:
        out = {"sensor_id": self.sensor_id}
        for f in FIELDS:
            out[f] = getattr(self, f)
        return out


# A partition result: sensor_id -> SensorPartial
Partials = Dict[str, SensorPartial]


def add_reading(partials: Partials, sensor_id: str, temp_c: int, hum_c: int) -> None:
    single = SensorPartial.of(sensor_id, temp_c, hum_c)
    current = partials.get(sensor_id)
    partials[sensor_id] = single if current is None else current.merge(single)


def merge_partials(results: Iterable[Mapping[str, SensorPartial]]) -> Partials:
    merged: Partials = {}
    for result in results:
        for sensor_id, partial in result.items():
            current = merged.get(sensor_id)
            merged[sensor_id] = partial if current is None else current.merge(partial)
    return dict(sorted(merged.items()))


def partials_to_rows(partials: Mapping[str, SensorPartial]) -> List[Tuple]:
    """Canonical, sorted tuple form (used for transport and hashing)."""
    return [partials[k].to_tuple() for k in sorted(partials)]


def partials_from_rows(rows: Iterable[Iterable]) -> Partials:
    out: Partials = {}
    for row in rows:
        p = SensorPartial.from_tuple(row)
        out[p.sensor_id] = p
    return dict(sorted(out.items()))
