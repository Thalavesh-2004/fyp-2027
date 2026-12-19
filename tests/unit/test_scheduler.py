import pytest

from core.config import DefenseSection
from core.events import Slice
from scheduler.adaptive_scheduler import AdaptiveScheduler, native_placement

EX = [f"exec-{i}" for i in range(1, 7)]
SL = [Slice(p, 0, 100) for p in range(6)]


def sched(**kw):
    return AdaptiveScheduler(EX, DefenseSection(**kw), seed=42)


def assign(s, batch=0, trust=None, drift=None, can_run=None, usable=None):
    trust = trust or {}
    drift = drift or {}
    return s.assign_primaries(batch, SL, lambda e: trust.get(e, 1.0), lambda e: drift.get(e, 0.0),
                              can_run or (lambda e: True), usable or (lambda e: True))


def test_native_placement_rotates():
    a = native_placement(EX, 0, SL)
    b = native_placement(EX, 1, SL)
    assert [e for _, e in a] == EX
    assert [e for _, e in b] == EX[1:] + EX[:1]


def test_one_partition_per_executor_when_all_healthy():
    placement, scores = assign(sched())
    assert sorted(e for _, e in placement) == EX
    assert set(scores) == set(EX)


def test_quarantined_executors_get_no_primaries():
    placement, _ = assign(sched(), can_run=lambda e: e != "exec-3")
    used = [e for _, e in placement]
    assert "exec-3" not in used and len(used) == 6
    assert max(used.count(e) for e in set(used)) == 2   # capacity ceil(6/5)


def test_slow_executor_avoided_while_alternatives_exist():
    placement, _ = assign(sched(), drift={"exec-2": 0.9})
    assert "exec-2" not in [e for _, e in placement]


def test_everyone_slow_still_schedules():
    placement, _ = assign(sched(), drift={e: 0.9 for e in EX})
    assert len(placement) == 6


def test_low_trust_loses_ties():
    placement, _ = AdaptiveScheduler(EX[:3], DefenseSection(), 1).assign_primaries(
        0, SL[:2], lambda e: 0.4 if e == "exec-1" else 1.0, lambda e: 0.0, lambda e: True, lambda e: True)
    assert "exec-1" not in [e for _, e in placement]


def test_all_quarantined_falls_back_to_most_trusted():
    trust = {e: 0.1 for e in EX}
    trust["exec-4"] = 0.2
    placement, _ = assign(sched(), trust=trust, can_run=lambda e: False)
    assert {e for _, e in placement} == {"exec-4"}


def test_all_evicted_raises():
    with pytest.raises(RuntimeError):
        assign(sched(), usable=lambda e: False)


def test_fairness_term():
    s = sched(fairness_window=10)
    assert s.fairness("exec-1", 5) == 1.0          # never ran
    s.last_primary["exec-1"] = 4
    assert s.fairness("exec-1", 9) == pytest.approx(0.5)
    assert s.fairness("exec-1", 40) == 1.0


def test_placement_is_deterministic():
    assert assign(sched(), batch=7)[0] == assign(sched(), batch=7)[0]


def test_select_verifiers_rules():
    s = sched()
    load = {}
    chosen = s.select_verifiers(0, SL[0], 2, exclude=["exec-1"], can_verify=lambda e: e != "exec-2",
                                trust=lambda e: 1.0, verify_load=load, trust_aware=True)
    assert len(chosen) == 2 and "exec-1" not in chosen and "exec-2" not in chosen
    assert all(load[e] == 1 for e in chosen)
    # asking for more than exist returns what exists (pipeline then falls back to the driver)
    few = s.select_verifiers(0, SL[1], 10, exclude=["exec-1"], can_verify=lambda e: e in ("exec-1", "exec-5"),
                             trust=lambda e: 1.0, verify_load={}, trust_aware=True)
    assert few == ["exec-5"]


def test_trust_aware_verifiers_prefer_trusted_and_spread_load():
    s = sched()
    trust = {"exec-2": 0.55}
    load = {}
    picks = [s.select_verifiers(0, SL[p], 1, exclude=[EX[p]], can_verify=lambda e: True,
                                trust=lambda e: trust.get(e, 1.0), verify_load=load, trust_aware=True)[0]
             for p in range(4)]
    assert "exec-2" not in picks
    assert len(set(picks)) == 4


def test_slow_verifier_deprioritised():
    s = sched()
    pick = s.select_verifiers(0, SL[0], 1, exclude=["exec-1"], can_verify=lambda e: True, trust=lambda e: 1.0,
                              verify_load={}, trust_aware=True, drift=lambda e: 0.0 if e == "exec-6" else 0.9)
    assert pick == ["exec-6"]
