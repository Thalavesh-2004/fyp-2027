import pytest

from core.config import ConfigError, from_dict, load_config
from tests.conftest import SCENARIO_DIR


def test_defaults_are_valid():
    cfg = from_dict({})
    assert cfg.num_batches == 200
    assert len(cfg.cluster.executors) == 6
    assert cfg.defense.mode == "none"


@pytest.mark.parametrize("bad", [
    {"attack": {"byzantine_executor": ["exec-1"]}},           # typo -> unknown key
    {"bogus_section": {}},
    {"workload": {"events_per_batch": 601}},                   # not divisible by partitions
    {"workload": {"total_events": 1000}},                      # not a multiple of the batch
    {"attack": {"enabled": True, "type": "VALUE_CORRUPTION", "intensity": 0.2}},  # no attacker
    {"attack": {"enabled": True, "type": "VALUE_CORRUPTION", "byzantine_executors": ["exec-9"],
                "intensity": 0.2}},                            # not in cluster
    {"attack": {"enabled": True, "type": "VALUE_CORRUPTION", "byzantine_executors": ["exec-1"]}},
    {"attack": {"type": "MELT"}},
    {"attack": {"enabled": True, "type": "DELAY", "byzantine_executors": ["exec-1"],
                "coordination": "collude"}},                   # collusion needs >= 2
    {"attack": {"schedule": {"type": "transient", "start": 5}}},  # missing end
    {"defense": {"mode": "magic"}},
    {"experiment": {"engine": "flink"}},
])
def test_invalid_configs_are_rejected(bad):
    with pytest.raises(ConfigError):
        from_dict(bad)


def test_run_id_and_hash():
    a = from_dict({"experiment": {"id": "x", "seed": 7}})
    b = from_dict({"experiment": {"id": "x", "seed": 7}, "storage": {"db_path": "elsewhere.db"}})
    c = from_dict({"experiment": {"id": "x", "seed": 8}})
    assert a.run_id == "x__sim__none__s7__r0"
    assert a.config_hash() == b.config_hash()  # storage location is not part of the experiment
    assert a.config_hash() != c.config_hash()


def test_default_magnitudes():
    vc = from_dict({"attack": {"enabled": True, "type": "VALUE_CORRUPTION", "variant": "stealthy",
                               "byzantine_executors": ["exec-1"], "intensity": 0.1}})
    wa = from_dict({"attack": {"enabled": True, "type": "WRONG_AGGREGATION",
                               "byzantine_executors": ["exec-1"], "intensity": 0.1}})
    assert vc.attack.effective_magnitude() == 0.5
    assert wa.attack.effective_magnitude() == 25.0


def test_every_scenario_file_loads():
    files = sorted(p for p in SCENARIO_DIR.glob("*.yaml") if not p.name.startswith("_"))
    assert len(files) >= 15
    ids = set()
    for path in files:
        cfg = load_config(str(path))
        assert cfg.experiment.id == path.stem
        ids.add(cfg.experiment.id)
    assert len(ids) == len(files)


def test_on_off_keys_survive_yaml():
    cfg = load_config(str(SCENARIO_DIR / "vc_20_on_off.yaml"))
    assert cfg.attack.schedule.type == "on_off"
    assert cfg.attack.schedule.on == 10 and cfg.attack.schedule.off == 10


def test_overrides_deep_merge():
    cfg = load_config(str(SCENARIO_DIR / "vc_20.yaml"), {"experiment": {"seed": 99}})
    assert cfg.seed == 99
    assert cfg.experiment.id == "vc_20"           # rest of the section kept
    assert cfg.attack.byzantine_executors == ["exec-3"]
