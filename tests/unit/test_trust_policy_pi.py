import pytest

from core.config import DefenseSection
from scheduler.pi_budget import PIController
from scheduler.policy import DEGRADED, EVICTED, HEALTHY, QUARANTINE, SUSPECT, TierPolicy
from trust.trust_registry import TrustRegistry


# ---------------------------------------------------------------- EMA
def test_ema_asymmetric_updates():
    r = TrustRegistry(["a"], "ema", DefenseSection())
    assert r.trust("a") == 1.0
    assert r.observe("a", False) == pytest.approx(0.5)     # 1 - 0.5*1
    assert r.observe("a", False) == pytest.approx(0.25)
    assert r.observe("a", True) == pytest.approx(0.25 + 0.2 * 0.75)
    assert (r.state["a"].passes, r.state["a"].failures) == (1, 2)


def test_ema_stays_in_unit_interval():
    r = TrustRegistry(["a"], "ema", DefenseSection(ema_alpha_fail=1.0, ema_alpha_pass=1.0))
    assert r.observe("a", False) == 0.0
    assert r.observe("a", True) == 1.0


def test_two_failures_quarantine_a_fresh_ema_executor():
    d = DefenseSection()
    r = TrustRegistry(["a"], "ema", d)
    pol = TierPolicy(["a"], d, {"a": 1.0})
    r.observe("a", False)
    assert pol.update("a", r.trust("a"), None)[0][0] == "DEMOTE" and pol.tier("a") == DEGRADED
    r.observe("a", False)
    assert pol.update("a", r.trust("a"), None)[0][0] == "QUARANTINE"


# ---------------------------------------------------------------- Beta-Bernoulli
def test_beta_update_math():
    d = DefenseSection()
    r = TrustRegistry(["a"], "beta", d)
    assert r.trust("a") == pytest.approx(0.9)
    r.observe("a", False)
    a, b = 0.95 * 9, 0.95 * 1 + 4.0
    assert r.trust("a") == pytest.approx(a / (a + b))
    assert r.state["a"].alpha == pytest.approx(a) and r.state["a"].beta == pytest.approx(b)


def test_beta_forgetting_bounds_evidence_mass():
    d = DefenseSection()
    r = TrustRegistry(["a"], "beta", d)
    for _ in range(2000):
        r.observe("a", True)
    assert r.state["a"].alpha <= d.beta_w_pass / (1 - d.beta_lambda) + 1e-6


def _fails_to_quarantine(lam):
    d = DefenseSection(beta_lambda=lam)
    r = TrustRegistry(["a"], "beta", d)
    for _ in range(1000):          # long honest history ("sleeper" banking credit)
        r.observe("a", True)
    n = 0
    while r.trust("a") >= d.t_suspect:
        r.observe("a", False)
        n += 1
    return n


def test_forgetting_defeats_a_sleeper():
    with_forgetting = _fails_to_quarantine(0.95)
    without = _fails_to_quarantine(1.0)
    assert with_forgetting <= 10          # closed form: n > ln(24/38)/ln(0.95) = 8.96
    assert without > 10 * with_forgetting


def test_unknown_trust_model():
    with pytest.raises(ValueError):
        TrustRegistry(["a"], "dirichlet", DefenseSection())


# ---------------------------------------------------------------- tiers (Algorithm 4)
def _pol(t=1.0, **kw):
    d = DefenseSection(**kw)
    return TierPolicy(["a"], d, {"a": t}), d


def test_raw_tier_boundaries():
    pol, _ = _pol()
    assert [pol.raw_tier(x) for x in (0.8, 0.79, 0.5, 0.49, 0.3, 0.29)] == \
        [HEALTHY, DEGRADED, DEGRADED, SUSPECT, SUSPECT, QUARANTINE]


def test_promotion_needs_hysteresis_and_moves_one_step():
    pol, _ = _pol()
    pol.update("a", 0.45, None)
    assert pol.tier("a") == SUSPECT
    assert pol.update("a", 0.52, None) == [] and pol.tier("a") == SUSPECT     # < 0.5 + 0.05
    pol.update("a", 0.95, None)
    assert pol.tier("a") == DEGRADED                                           # one step only
    pol.update("a", 0.95, None)
    assert pol.tier("a") == HEALTHY


def test_no_flapping_around_a_threshold():
    pol, _ = _pol()
    events = []
    for t in [0.79, 0.81, 0.79, 0.82, 0.78, 0.84]:
        events += pol.update("a", t, None)
    assert [a for a, _ in events] == ["DEMOTE"]
    assert pol.tier("a") == DEGRADED


def test_sampling_probability_and_k_per_tier():
    pol, d = _pol()
    assert pol.sampling_p("a") == d.p_healthy and pol.k("a") == d.k_default
    assert pol.sampling_p("a", budget_scale=4.0) == pytest.approx(0.2)
    pol.update("a", 0.6, None)
    assert pol.sampling_p("a", 10.0) == 1.0                                    # capped
    pol.update("a", 0.4, None)
    assert pol.tier("a") == SUSPECT and pol.sampling_p("a", 0.5) == 1.0 and pol.k("a") == d.k_suspect


def test_quarantine_readmission_needs_consecutive_canaries_and_trust():
    pol, d = _pol()
    pol.update("a", 0.2, None)
    assert pol.tier("a") == QUARANTINE and not pol.can_run_primary("a") and not pol.can_verify("a")
    for _ in range(d.readmit_passes - 1):
        pol.update("a", 0.9, True)
    pol.update("a", 0.9, False)                                                # streak broken
    assert pol.tier("a") == QUARANTINE
    for _ in range(d.readmit_passes):
        pol.update("a", 0.2, True)                                             # passes but trust too low
    assert pol.tier("a") == QUARANTINE
    events = pol.update("a", 0.36, True)
    assert events[0][0] == "READMIT" and pol.tier("a") == SUSPECT              # probation


def test_eviction_is_terminal():
    pol, _ = _pol(evict_after=3)
    pol.update("a", 0.1, None)
    for _ in range(2):
        assert pol.update("a", 0.1, False) == []
    assert pol.update("a", 0.1, False)[0][0] == "EVICT"
    assert pol.tier("a") == EVICTED
    assert pol.update("a", 1.0, True) == [] and pol.tier("a") == EVICTED


def test_canary_cadence():
    pol, _ = _pol(canary_every=5)
    pol.update("a", 0.1, None)
    assert [b for b in range(12) if pol.needs_canary("a", b)] == [0, 5, 10]


# ---------------------------------------------------------------- PI controller
def test_pi_converges_on_a_linear_plant():
    pi = PIController(0.10, 2.0, 0.5, 0.5, 4.0)
    y = 0.0
    for _ in range(200):
        u = pi.step(y).output_scale
        y = 0.05 * u                    # plant: overhead proportional to the sampling scale
    assert y == pytest.approx(0.10, abs=1e-3)
    assert pi.u == pytest.approx(2.0, abs=0.05)


def test_pi_output_is_clamped():
    pi = PIController(0.10, 2.0, 0.5, 0.5, 4.0)
    for _ in range(100):
        pi.step(0.0)                     # plant cannot reach the setpoint
    assert pi.u == pytest.approx(4.0)
    assert pi.integral == pytest.approx((4.0 - 1.0 - 2.0 * 0.10) / 0.5)   # clamped at saturation
    pi2 = PIController(0.10, 2.0, 0.5, 0.5, 4.0)
    for _ in range(100):
        pi2.step(1.0)
    assert pi2.u == pytest.approx(0.5)


def test_pi_anti_windup_recovers_quickly():
    pi = PIController(0.10, 2.0, 0.5, 0.5, 4.0)
    for _ in range(500):
        pi.step(0.0)                     # long saturation
    assert pi.integral < 10.0            # integral frozen, not 500 * 0.1 = 50
    steps = 0
    while pi.step(0.30).output_scale >= 4.0:   # overshoot: must come off the ceiling fast
        steps += 1
    assert steps <= 3
