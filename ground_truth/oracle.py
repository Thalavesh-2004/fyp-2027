"""Independent ground-truth oracle (evaluation only, never used by defences).

Deliberately a separate implementation from ``engine.task_fn`` and
``core.partials``: plain dictionaries and integer arithmetic, computed directly
from the raw log. If both implementations agree on honest runs, a bug in the
shared aggregation code cannot hide an attack.

Because all statistics are exact integers (centi-units), correctness is **exact
equality** of every field (count, sum, min, max, sumsq for both temperature and
humidity). No float tolerance is involved.
"""
from __future__ import annotations

from typing import Dict, Iterable, List, Mapping, Tuple

from core.events import Record

Stats = Dict[str, int]
STAT_FIELDS = ("count", "t_sum", "t_min", "t_max", "t_sumsq", "h_sum", "h_min", "h_max", "h_sumsq")


def _centi(x: float) -> int:
    # independent of core.fixedpoint on purpose (same rule, separate code)
    return int(round(x * 100))


def expected_stats(records: Iterable[Record]) -> Dict[str, Stats]:
    out: Dict[str, Stats] = {}
    for r in records:
        t, h = _centi(r.temperature), _centi(r.humidity)
        s = out.get(r.sensor_id)
        if s is None:
            out[r.sensor_id] = {"count": 1, "t_sum": t, "t_min": t, "t_max": t, "t_sumsq": t * t,
                                "h_sum": h, "h_min": h, "h_max": h, "h_sumsq": h * h}
            continue
        s["count"] += 1
        s["t_sum"] += t
        s["t_min"] = t if t < s["t_min"] else s["t_min"]
        s["t_max"] = t if t > s["t_max"] else s["t_max"]
        s["t_sumsq"] += t * t
        s["h_sum"] += h
        s["h_min"] = h if h < s["h_min"] else s["h_min"]
        s["h_max"] = h if h > s["h_max"] else s["h_max"]
        s["h_sumsq"] += h * h
    return dict(sorted(out.items()))


def diff(actual: Mapping[str, Mapping[str, int]], expected: Mapping[str, Stats]
         ) -> List[Tuple[str, str]]:
    """List of ``(sensor_id, field)`` that differ (missing sensors report field '*')."""
    problems: List[Tuple[str, str]] = []
    for sensor_id in sorted(set(actual) | set(expected)):
        a, e = actual.get(sensor_id), expected.get(sensor_id)
        if a is None or e is None:
            problems.append((sensor_id, "*"))
            continue
        for f in STAT_FIELDS:
            if int(a[f]) != int(e[f]):
                problems.append((sensor_id, f))
    return problems


def is_correct(actual: Mapping[str, Mapping[str, int]], expected: Mapping[str, Stats]) -> bool:
    return not diff(actual, expected)
