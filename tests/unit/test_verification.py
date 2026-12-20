import pytest

from core.config import DefenseSection, WorkloadSection
from core.events import Slice
from core.partials import SensorPartial
from verification import invariants
from verification.detector import TimelinessTracker, TimingVerdict, latency_verdicts, sampled
from verification.verifier import FAIL, INVARIANT_FAIL, PASS, Vote, decide, driver_only

W = WorkloadSection()
S = Slice(0, 0, 4)


def _partials(readings):
    out = {}
    for sid, t, h in readings:
        p = SensorPartial.of(sid, t, h)
        out[sid] = p if sid not in out else out[sid].merge(p)
    return out


HONEST = _partials([("S001", 2000, 5000), ("S001", 3000, 6000), ("S002", 2500, 4000), ("S002", 4400, 8900)])


# ---------------------------------------------------------------- invariants
def test_honest_output_passes_invariants():
    assert invariants.check(HONEST, S, W) == []


def test_dropped_record_breaks_completeness():
    dropped = _partials([("S001", 2000, 5000), ("S002", 2500, 4000), ("S002", 4400, 8900)])
    assert any("offset range" in v for v in invariants.check(dropped, S, W))


def test_overt_value_corruption_leaves_physical_range():
    p = dict(HONEST)
    p["S001"] = _partials([("S001", 7000, 5000), ("S001", 3000, 6000)])["S001"]
    assert any("physical range" in v for v in invariants.check(p, S, W))


def test_forged_sum_puts_mean_outside_min_max():
    p = dict(HONEST)
    p["S001"] = HONEST["S001"].replace(t_sum=HONEST["S001"].t_sum + 2500 * 2)
    assert any("mean outside" in v for v in invariants.check(p, S, W))


def test_negative_variance_detected():
    p = dict(HONEST)
    p["S002"] = HONEST["S002"].replace(t_sumsq=1)
    assert any("negative variance" in v for v in invariants.check(p, S, W))


def test_min_greater_than_max_detected():
    p = dict(HONEST)
    p["S001"] = HONEST["S001"].replace(t_min=3500, t_max=3000)
    assert any("min > max" in v for v in invariants.check(p, S, W))


def test_stealthy_shift_passes_invariants():
    p = dict(HONEST)
    p["S001"] = HONEST["S001"].replace(t_sum=HONEST["S001"].t_sum + 30 * 2)  # +0.30 mean, in range
    assert invariants.check(p, S, W) == []


# ---------------------------------------------------------------- latency drift
D = DefenseSection()


def test_identical_durations_are_never_late():
    assert not any(v.late for v in latency_verdicts([4.0] * 6, D))


def test_single_straggler_is_late():
    v = latency_verdicts([4.0, 4.0, 504.0, 4.0, 4.0, 4.0], D)
    assert [x.late for x in v] == [False, False, True, False, False, False]
    assert v[2].z > D.latency_z


def test_small_excess_is_not_late():
    v = latency_verdicts([4.0, 4.0, 40.0, 4.0, 4.0, 4.0], D)  # z is large but < 50 ms excess
    assert not any(x.late for x in v)


def test_cluster_wide_slowdown_penalises_no_one():
    assert not any(v.late for v in latency_verdicts([800.0, 810.0, 790.0, 805.0, 795.0, 800.0], D))


def test_noisy_peers_need_a_real_outlier():
    noisy = [100.0, 130.0, 90.0, 160.0, 120.0, 110.0]
    assert not any(v.late for v in latency_verdicts(noisy, D))
    assert latency_verdicts(noisy + [700.0], D)[-1].late


def test_timeliness_tracker_ema_and_idle_decay():
    t = TimelinessTracker(["a"], beta=0.3)
    t.observe("a", TimingVerdict(10.0, True))
    assert t.d["a"] == pytest.approx(0.3)
    t.observe("a", TimingVerdict(0.0, False))
    assert t.d["a"] == pytest.approx(0.21)
    before = t.d["a"]
    t.idle("a")
    assert t.d["a"] == pytest.approx(before * (1 - 0.3 / 4))


def test_sampling_is_deterministic_and_calibrated():
    assert sampled(0.3, 42, 7, 2) == sampled(0.3, 42, 7, 2)
    hits = sum(sampled(0.1, 42, b, p) for b in range(2000) for p in range(6))
    assert 0.09 < hits / 12000 < 0.11
    assert not sampled(0.0, 42, 1, 1) and sampled(1.0, 42, 1, 1)


# ---------------------------------------------------------------- quorum (Algorithm 2)
GOOD, BAD, OTHER = "h_good", "h_bad", "h_other"
PG, PB = {"g": 1}, {"b": 1}


class Driver:
    def __init__(self, h=GOOD, p=PG):
        self.calls, self.h, self.p = 0, h, p

    def __call__(self):
        self.calls += 1
        return self.h, self.p


def v(e, h, eligible=True, valid=True):
    return Vote(e, h, PG if h == GOOD else PB, eligible, valid)


def test_k1_agreement_passes_without_driver():
    drv = Driver()
    d = decide("p", GOOD, PG, True, [v("a", GOOD)], 1, drv)
    assert d.verdict == PASS and not d.driver_used and drv.calls == 0
    assert d.observations == {"a": True, "p": True}


def test_k1_disagreement_is_a_tie_broken_by_driver_primary_wrong():
    drv = Driver()
    d = decide("p", BAD, PB, True, [v("a", GOOD)], 1, drv)
    assert d.verdict == FAIL and d.driver_used and d.reason == "tie_broken"
    assert d.authoritative_partials == PG and d.recovered
    assert d.observations == {"a": True, "p": False}


def test_k1_disagreement_lying_verifier_is_penalised():
    drv = Driver()
    d = decide("p", GOOD, PG, True, [v("a", BAD)], 1, drv)
    assert d.verdict == PASS and d.driver_used
    assert d.observations == {"a": False, "p": True}
    assert d.authoritative_partials == PG and not d.recovered


def test_k2_unanimous_verifiers_overrule_primary_without_driver():
    drv = Driver()
    d = decide("p", BAD, PB, True, [v("a", GOOD), v("b", GOOD)], 2, drv)
    assert d.verdict == FAIL and not d.driver_used and d.reason == "quorum"
    assert d.observations == {"a": True, "b": True, "p": False}


def test_k2_split_verifiers_go_to_driver():
    drv = Driver()
    d = decide("p", GOOD, PG, True, [v("a", GOOD), v("b", OTHER)], 2, drv)
    assert d.verdict == PASS and d.driver_used and d.reason == "tie_broken"
    assert d.observations == {"a": True, "b": False, "p": True}


def test_insufficient_eligible_votes_fall_back_to_driver():
    drv = Driver()
    votes = [v("p", GOOD), v("q", GOOD, eligible=False), v("a", GOOD), v("a", GOOD)]  # self, quarantined, dup
    d = decide("p", GOOD, PG, True, votes, 2, drv)
    assert d.reason == "fallback" and d.driver_used and d.k_obtained == 1
    assert d.counted == ["a"]


def test_invalid_verifier_output_is_discarded_and_penalised():
    drv = Driver()
    d = decide("p", GOOD, PG, True, [v("x", BAD, valid=False), v("a", GOOD)], 1, drv)
    assert d.verdict == PASS and not d.driver_used and d.counted == ["a"]
    assert d.observations["x"] is False


def test_primary_invariant_failure_is_reported_and_recovered():
    drv = Driver()
    d = decide("p", BAD, PB, False, [v("a", GOOD), v("b", GOOD)], 2, drv)
    assert d.verdict == INVARIANT_FAIL and d.recovered and d.authoritative_partials == PG


def test_colluding_quorum_boundary():
    """f >= k colluders who form the whole quorum win. This is the documented limit."""
    drv = Driver()
    d = decide("p", BAD, PB, True, [v("colluder", BAD)], 1, drv)
    assert d.verdict == PASS and drv.calls == 0
    d2 = decide("p", BAD, PB, True, [v("colluder", BAD), v("honest", GOOD)], 2, drv)
    assert d2.verdict == FAIL and d2.driver_used               # one honest verifier is enough to escalate
    assert d2.observations == {"colluder": False, "honest": True, "p": False}


def test_extra_votes_beyond_k_are_ignored():
    drv = Driver()
    d = decide("p", GOOD, PG, True, [v("a", GOOD), v("b", BAD)], 1, drv)
    assert d.verdict == PASS and d.counted == ["a"] and "b" not in d.observations


def test_driver_only_mode():
    drv = Driver()
    assert driver_only("p", GOOD, PG, True, drv).verdict == PASS
    d = driver_only("p", BAD, PB, True, drv)
    assert d.verdict == FAIL and d.authoritative_partials == PG and drv.calls == 2
    assert driver_only("p", BAD, PB, False, drv).verdict == INVARIANT_FAIL
