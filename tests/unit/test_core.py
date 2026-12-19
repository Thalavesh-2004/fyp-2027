import itertools

import pytest

from core import drng
from core.fixedpoint import from_fixed, to_fixed
from core.partials import SensorPartial, merge_partials, partials_from_rows, partials_to_rows


# ---------------------------------------------------------------- drng
def test_uniform_is_deterministic_and_in_range():
    a = [drng.uniform(42, "vc", 3, 1, off) for off in range(1000)]
    b = [drng.uniform(42, "vc", 3, 1, off) for off in range(1000)]
    assert a == b
    assert all(0.0 <= x < 1.0 for x in a)


def test_uniform_is_order_independent():
    keys = [("vc", b, p, o) for b in range(3) for p in range(2) for o in range(5)]
    forward = {k: drng.uniform(7, *k) for k in keys}
    backward = {k: drng.uniform(7, *k) for k in reversed(keys)}
    assert forward == backward


def test_uniform_depends_on_seed_and_every_key():
    base = drng.uniform(42, "vc", 1, 2, 3)
    assert base != drng.uniform(43, "vc", 1, 2, 3)
    assert base != drng.uniform(42, "wa", 1, 2, 3)
    assert base != drng.uniform(42, "vc", 9, 2, 3)
    assert base != drng.uniform(42, "vc", 1, 9, 3)
    assert base != drng.uniform(42, "vc", 1, 2, 9)


def test_bernoulli_extremes_and_frequency():
    assert not drng.bernoulli(0.0, 1, "x")
    assert drng.bernoulli(1.0, 1, "x")
    hits = sum(drng.bernoulli(0.2, 42, "f", i) for i in range(20_000))
    assert 0.18 < hits / 20_000 < 0.22


# ---------------------------------------------------------------- fixed point
def test_every_two_decimal_reading_round_trips_exactly():
    for cents in range(1500, 4501):
        value = round(cents / 100, 2)
        assert to_fixed(value) == cents
        assert from_fixed(to_fixed(value)) == value


def test_known_float_traps():
    assert to_fixed(25.345) == 2535 or to_fixed(25.345) == 2534  # value itself is not 2-decimal exact
    assert to_fixed(0.29) == 29
    assert to_fixed(44.99) == 4499
    assert to_fixed(-0.5) == -50


# ---------------------------------------------------------------- partials
def _p(sensor, readings):
    out = None
    for t, h in readings:
        single = SensorPartial.of(sensor, t, h)
        out = single if out is None else out.merge(single)
    return out


def test_merge_is_associative_and_commutative():
    readings = [(2512, 5000), (3000, 4000), (1999, 8999), (4500, 3000), (2222, 6100)]
    orders = list(itertools.permutations(readings))[:24]
    results = {_p("S001", order) for order in orders}
    assert len(results) == 1
    p = results.pop()
    assert p.count == 5
    assert p.t_sum == sum(t for t, _ in readings)
    assert p.t_min == 1999 and p.t_max == 4500
    assert p.t_sumsq == sum(t * t for t, _ in readings)


def test_merge_rejects_different_sensors():
    with pytest.raises(ValueError):
        SensorPartial.of("S001", 1, 1).merge(SensorPartial.of("S002", 1, 1))


def test_merge_partials_and_row_round_trip():
    a = {"S002": SensorPartial.of("S002", 100, 200), "S001": SensorPartial.of("S001", 300, 400)}
    b = {"S001": SensorPartial.of("S001", 500, 600)}
    merged = merge_partials([a, b])
    assert list(merged) == ["S001", "S002"]
    assert merged["S001"].count == 2 and merged["S001"].t_sum == 800
    assert partials_from_rows(partials_to_rows(merged)) == merged


def test_avg_reporting():
    p = _p("S001", [(2500, 5000), (2600, 5100)])
    assert p.avg_temperature == 25.5
    assert p.avg_humidity == 50.5
