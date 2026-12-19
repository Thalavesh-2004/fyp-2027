import pytest

from attacks.model import AttackModel
from attacks.schedules import is_active
from core.config import ScheduleSection, from_dict
from core.events import Record, Slice
from engine.task_fn import TaskSpec, execute_task
from ground_truth import oracle
from producer.event_log import EventLog, batch_slices
from producer.generator import generate_events

BYZ = "exec-3"


def make(attack: dict, seed: int = 42, total: int = 6000):
    cfg = from_dict({"experiment": {"seed": seed}, "workload": {"total_events": total},
                     "attack": {"enabled": True, "byzantine_executors": [BYZ], **attack}})
    log = EventLog(generate_events(cfg.workload, seed), cfg.workload.partitions)
    return AttackModel(cfg.attack, cfg.workload, seed), log, cfg


def run(model, log, executor, batch=0, partition=0, sleep=None):
    s = batch_slices(model_cfg_workload(log), batch)[partition]
    return execute_task(TaskSpec(batch, s), log.read(s), executor, model, sleep=sleep)


def model_cfg_workload(log):
    from core.config import WorkloadSection
    return WorkloadSection(total_events=log.end_offset(0) * log.partitions)


def honest(log, batch=0, partition=0):
    return run(None, log, "exec-1", batch, partition)


# ---------------------------------------------------------------- schedules
@pytest.mark.parametrize("sched,active", [
    (dict(type="always"), {0: True, 5: True}),
    (dict(type="sleeper", start=10), {9: False, 10: True, 99: True}),
    (dict(type="transient", start=5, end=8), {4: False, 5: True, 7: True, 8: False}),
    (dict(type="on_off", start=2, on=3, off=2), {1: False, 2: True, 4: True, 5: False, 6: False, 7: True}),
])
def test_schedules(sched, active):
    s = ScheduleSection(**sched)
    for batch, expected in active.items():
        assert is_active(s, batch) is expected


# ---------------------------------------------------------------- scoping
@pytest.mark.parametrize("attack", [
    {"type": "VALUE_CORRUPTION", "intensity": 1.0},
    {"type": "DROP_COMPUTATION", "intensity": 1.0},
    {"type": "WRONG_AGGREGATION", "intensity": 1.0},
    {"type": "DELAY"},
])
def test_honest_executors_are_never_attacked(attack):
    model, log, _ = make(attack)
    for ex in ("exec-1", "exec-2", "exec-4", "exec-5", "exec-6"):
        out = run(model, log, ex)
        assert not out.attack_active
        assert out.partials == honest(log).partials


def test_disabled_attack_is_inert():
    cfg = from_dict({"attack": {"enabled": False, "type": "VALUE_CORRUPTION",
                                "byzantine_executors": [BYZ], "intensity": 1.0}})
    model = AttackModel(cfg.attack, cfg.workload, 42)
    assert model.type == "NONE"
    _, log, _ = make({"type": "DELAY"})
    assert run(model, log, BYZ).partials == honest(log).partials


def test_task_probability_and_schedule_gate():
    model, log, _ = make({"type": "VALUE_CORRUPTION", "intensity": 1.0, "task_probability": 0.0})
    assert not run(model, log, BYZ).attack_active
    model, log, _ = make({"type": "VALUE_CORRUPTION", "intensity": 1.0,
                          "schedule": {"type": "sleeper", "start": 3}})
    assert not run(model, log, BYZ, batch=2).attack_active
    assert run(model, log, BYZ, batch=3).attack_active


# ---------------------------------------------------------------- VALUE_CORRUPTION
def test_value_corruption_overt_shifts_target_only():
    model, log, _ = make({"type": "VALUE_CORRUPTION", "intensity": 1.0})
    out, ref = run(model, log, BYZ), honest(log)
    assert out.records_modified == out.input_count == 100
    for sid, p in out.partials.items():
        r = ref.partials[sid]
        assert p.count == r.count
        assert p.t_sum == r.t_sum + 5000 * p.count       # +50.00 on every reading
        assert (p.h_sum, p.h_min, p.h_max) == (r.h_sum, r.h_min, r.h_max)


def test_value_corruption_stealthy_stays_in_physical_range():
    model, log, cfg = make({"type": "VALUE_CORRUPTION", "variant": "stealthy", "intensity": 1.0},
                           total=600 * 50)
    for b in range(50):
        for p in range(6):
            out = run(model, log, BYZ, batch=b, partition=p)
            assert out.records_modified > 0
            for part in out.partials.values():
                assert 1500 <= part.t_min and part.t_max <= 4500


def test_value_corruption_intensity_is_per_record():
    model, log, _ = make({"type": "VALUE_CORRUPTION", "intensity": 0.2}, total=600 * 50)
    modified = total = 0
    for b in range(50):
        for p in range(6):
            out = run(model, log, BYZ, batch=b, partition=p)
            modified += out.records_modified
            total += out.input_count
    assert 0.17 < modified / total < 0.23


# ---------------------------------------------------------------- DROP
def test_drop_reduces_count_only_on_attacker():
    model, log, _ = make({"type": "DROP_COMPUTATION", "intensity": 0.2}, total=600 * 20)
    dropped = 0
    for b in range(20):
        out = run(model, log, BYZ, batch=b)
        assert out.processed_count == out.input_count - out.records_dropped
        assert sum(p.count for p in out.partials.values()) == out.processed_count
        dropped += out.records_dropped
    assert 0.15 < dropped / 2000 < 0.25


# ---------------------------------------------------------------- WRONG_AGGREGATION (bug fix)
def test_wrong_aggregation_never_touches_raw_records():
    model, log, _ = make({"type": "WRONG_AGGREGATION", "intensity": 1.0})
    out, ref = run(model, log, BYZ), honest(log)
    assert out.records_modified == 0 and out.records_dropped == 0
    assert out.partials_forged == len(out.partials)
    for sid, p in out.partials.items():
        r = ref.partials[sid]
        assert (p.count, p.t_min, p.t_max, p.t_sumsq) == (r.count, r.t_min, r.t_max, r.t_sumsq)
        assert p.t_sum == r.t_sum + 2500 * r.count     # mean shifted by +25.00


def test_wrong_aggregation_stealthy_mean_within_min_max():
    model, log, _ = make({"type": "WRONG_AGGREGATION", "variant": "stealthy", "intensity": 1.0},
                         total=600 * 30)
    forged = 0
    for b in range(30):
        for p in range(6):
            out, ref = run(model, log, BYZ, b, p), honest(log, b, p)
            forged += out.partials_forged
            for sid, part in out.partials.items():
                mean = part.t_sum / part.count
                assert part.t_min <= mean <= part.t_max
                assert abs(part.t_sum - ref.partials[sid].t_sum) in (0, 30 * part.count)
    assert forged > 0


# ---------------------------------------------------------------- DELAY (bug fix)
def test_delay_sleeps_once_per_attacked_task_and_output_is_correct():
    model, log, _ = make({"type": "DELAY", "delay_ms": 250})
    calls = []
    for b in range(5):
        out = run(model, log, BYZ, batch=b, sleep=calls.append)
        assert out.injected_delay_ms == 250
        assert out.partials == honest(log, batch=b).partials
    assert calls == [0.25] * 5          # exactly one stall per task, in every batch


def test_delay_task_probability():
    model, log, _ = make({"type": "DELAY", "task_probability": 0.2}, total=600 * 200)
    hits = sum(run(model, log, BYZ, batch=b, partition=p).injected_delay_ms > 0
               for b in range(200) for p in range(6))
    assert 0.15 < hits / 1200 < 0.25


# ---------------------------------------------------------------- determinism & collusion
def test_attack_is_deterministic_across_instances_and_record_order():
    a, log, _ = make({"type": "VALUE_CORRUPTION", "intensity": 0.3})
    b, _, _ = make({"type": "VALUE_CORRUPTION", "intensity": 0.3})
    s = batch_slices(model_cfg_workload(log), 4)[2]
    recs = log.read(s)
    out1 = execute_task(TaskSpec(4, s), recs, BYZ, a)
    out2 = execute_task(TaskSpec(4, s), list(reversed(recs)), BYZ, b)
    assert out1.partials == out2.partials
    assert out1.records_modified == out2.records_modified


def _two_attackers(coordination):
    cfg = from_dict({"workload": {"total_events": 6000},
                     "attack": {"enabled": True, "type": "VALUE_CORRUPTION", "intensity": 0.3,
                                "byzantine_executors": ["exec-3", "exec-5"], "coordination": coordination}})
    log = EventLog(generate_events(cfg.workload, 42), 6)
    model = AttackModel(cfg.attack, cfg.workload, 42)
    s = batch_slices(cfg.workload, 1)[0]
    o3 = execute_task(TaskSpec(1, s), log.read(s), "exec-3", model)
    o5 = execute_task(TaskSpec(1, s), log.read(s), "exec-5", model)
    return o3, o5


def test_independent_faults_disagree():
    o3, o5 = _two_attackers("independent")
    assert o3.partials != o5.partials


def test_colluders_agree_bit_for_bit():
    o3, o5 = _two_attackers("collude")
    assert o3.partials == o5.partials
    assert o3.records_modified > 0


# ---------------------------------------------------------------- oracle agreement
def test_honest_task_matches_independent_oracle():
    _, log, _ = make({"type": "DELAY"}, total=600 * 10)
    for b in range(10):
        for p in range(6):
            out = honest(log, b, p)
            s = batch_slices(model_cfg_workload(log), b)[p]
            expected = oracle.expected_stats(log.read(s))
            assert oracle.is_correct({k: v.to_dict() for k, v in out.partials.items()}, expected)
