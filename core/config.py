"""Validated experiment configuration.

Configs are YAML files under ``experiments/scenarios/``. Unknown keys are rejected
so that a typo (``byzantine_executor``) can never silently produce a run without
an attacker.
"""
from __future__ import annotations

import dataclasses
import hashlib
import json
import os
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional

import yaml

ENGINES = ("sim", "spark")
ATTACK_TYPES = ("NONE", "VALUE_CORRUPTION", "WRONG_AGGREGATION", "DROP_COMPUTATION", "DELAY")
ATTACK_VARIANTS = ("overt", "stealthy")
SCHEDULE_TYPES = ("always", "on_off", "sleeper", "transient")
COORDINATION = ("independent", "collude")
# Every defence mode in the approved Phase-II design. Stage 0.5 implements ``none``;
# the engine refuses the others until their stage lands (no silent fallback).
DEFENSE_MODES = (
    "none", "invariants_only", "spark_speculation", "full_replication",
    "static_sampling", "trust_adaptive_ema", "trust_adaptive_beta", "driver_verify",
)

# Default attack magnitudes per (type, variant), in natural units.
DEFAULT_MAGNITUDE = {
    ("VALUE_CORRUPTION", "overt"): 50.0,
    ("VALUE_CORRUPTION", "stealthy"): 0.5,
    ("WRONG_AGGREGATION", "overt"): 25.0,
    ("WRONG_AGGREGATION", "stealthy"): 0.3,
}


class ConfigError(ValueError):
    pass


@dataclass
class ExperimentSection:
    id: str = "unnamed"
    name: str = ""
    engine: str = "sim"
    seed: int = 42
    repetition: int = 0


@dataclass
class WorkloadSection:
    total_events: int = 120_000
    sensor_count: int = 5
    partitions: int = 6
    events_per_batch: int = 600
    events_per_second: int = 2_000
    temp_min: float = 15.0
    temp_max: float = 45.0
    humidity_min: float = 30.0
    humidity_max: float = 90.0


@dataclass
class ClusterSection:
    executors: List[str] = field(default_factory=lambda: [f"exec-{i}" for i in range(1, 7)])


@dataclass
class ScheduleSection:
    type: str = "always"
    start: int = 0          # first batch the schedule can be active (sleeper/on_off/transient)
    end: Optional[int] = None  # transient: exclusive end batch
    on: int = 10            # on_off: active batches per period
    off: int = 10           # on_off: inactive batches per period


@dataclass
class AttackSection:
    enabled: bool = False
    type: str = "NONE"
    variant: str = "overt"
    byzantine_executors: List[str] = field(default_factory=list)
    task_probability: float = 1.0   # P(a task on a Byzantine executor is attacked | schedule active)
    intensity: float = 0.0          # VC/DROP: per-record prob.; WA: per-sensor-partial prob.
    magnitude: Optional[float] = None
    target_field: str = "temperature"
    delay_ms: int = 500
    coordination: str = "independent"
    schedule: ScheduleSection = field(default_factory=ScheduleSection)

    def effective_magnitude(self) -> float:
        if self.magnitude is not None:
            return float(self.magnitude)
        return DEFAULT_MAGNITUDE.get((self.type, self.variant), 0.0)

    @property
    def active(self) -> bool:
        return self.enabled and self.type != "NONE" and bool(self.byzantine_executors)


@dataclass
class DefenseSection:
    """Control-plane parameters. Each mode reads only the fields it needs (see verification/modes.py)."""
    mode: str = "none"
    # --- trust (Algorithm 3) ---
    trust_model: str = "ema"            # used by driver_verify; trust_adaptive_* fix it by name
    init_trust: float = 1.0             # EMA initial trust
    ema_alpha_pass: float = 0.20
    ema_alpha_fail: float = 0.50
    beta_prior_alpha: float = 9.0       # optimistic prior, E[T] = 0.9
    beta_prior_beta: float = 1.0
    beta_lambda: float = 0.95           # forgetting factor (defeats long-honest sleepers)
    beta_w_pass: float = 1.0
    beta_w_fail: float = 4.0            # asymmetric penalty
    # --- tiers (Algorithm 4) ---
    t_healthy: float = 0.80
    t_degraded: float = 0.50
    t_suspect: float = 0.30             # below this: QUARANTINE
    hysteresis: float = 0.05
    p_healthy: float = 0.05
    p_degraded: float = 0.25
    k_default: int = 1
    k_suspect: int = 2
    readmit_passes: int = 5             # consecutive canary passes to leave QUARANTINE
    canary_every: int = 5               # canary period (batches) for quarantined executors
    evict_after: Optional[int] = None   # quarantined batches before EVICT (None = never)
    # --- PI overhead-budget controller (D9) ---
    pi_enabled: bool = True
    pi_setpoint: float = 0.10           # target *discretionary* (sampled) re-executed-record fraction
    pi_kp: float = 2.0
    pi_ki: float = 0.5
    pi_u_min: float = 0.5
    pi_u_max: float = 4.0
    # --- timeliness D_e (separate from integrity trust) ---
    latency_z: float = 3.5
    latency_min_excess_ms: float = 150.0  # > 2x the largest clean-cluster excess measured (70 ms, Stage 2)
    timeliness_beta: float = 0.30
    timeliness_demote: float = 0.25     # one LATE (beta=0.3) demotes; decays back within a few idle batches
    # --- priority score S_e (Algorithm 5) ---
    w_trust: float = 0.50
    w_load: float = 0.25
    w_drift: float = 0.15
    w_fair: float = 0.10
    fairness_window: int = 10
    # --- baselines ---
    static_p: float = 0.10              # static_sampling
    replication: int = 2                # full_replication: total copies per partition
    spec_multiplier: float = 1.5        # spark_speculation (modeled in SimEngine)
    spec_quantile: float = 0.75
    spec_min_runtime_ms: float = 100.0


@dataclass
class SimTimingSection:
    """Deterministic cost model for SimEngine (results are labelled 'modeled')."""
    per_record_us: float = 20.0
    task_overhead_ms: float = 2.0
    driver_commit_ms: float = 1.0


@dataclass
class SparkSection:
    """SparkEngine runtime settings (SimEngine ignores this section).

    Executor identity is the worker *host*: logical executor ``exec-k`` is the
    single executor on worker ``spark-worker-k`` (6 workers x 1 core). Spark
    executor IDs are ephemeral (they change when capacity is restored), so
    trust is never keyed on them.
    """
    bootstrap: str = "kafka:9092"
    topic_prefix: str = "fyp"
    ui_url: str = "http://localhost:4040"
    host_map: Dict[str, str] = field(default_factory=dict)  # empty: exec-k -> spark-worker-k
    locality_wait_s: float = 3.0        # routed tasks wait this long for their preferred host
    executor_memory: str = "512m"
    startup_timeout_s: float = 120.0
    kafka_timeout_ms: int = 10_000
    rest_timeout_s: float = 20.0

    def hosts(self, executors: List[str]) -> Dict[str, str]:
        return {e: self.host_map.get(e) or e.replace("exec-", "spark-worker-", 1) for e in executors}


@dataclass
class StorageSection:
    db_path: str = ""
    output_dir: str = ""

    def resolved_db_path(self) -> str:
        return self.db_path or os.environ.get("FYP_DB_PATH", "output/experiments.db")

    def resolved_output_dir(self) -> str:
        return self.output_dir or os.environ.get("FYP_OUTPUT_DIR", "output/experiment_results")


@dataclass
class Config:
    experiment: ExperimentSection = field(default_factory=ExperimentSection)
    workload: WorkloadSection = field(default_factory=WorkloadSection)
    cluster: ClusterSection = field(default_factory=ClusterSection)
    attack: AttackSection = field(default_factory=AttackSection)
    defense: DefenseSection = field(default_factory=DefenseSection)
    sim_timing: SimTimingSection = field(default_factory=SimTimingSection)
    spark: SparkSection = field(default_factory=SparkSection)
    storage: StorageSection = field(default_factory=StorageSection)

    # ------------------------------------------------------------------
    @property
    def seed(self) -> int:
        return self.experiment.seed

    @property
    def num_batches(self) -> int:
        w = self.workload
        return (w.total_events + w.events_per_batch - 1) // w.events_per_batch

    @property
    def run_id(self) -> str:
        e = self.experiment
        return f"{e.id}__{e.engine}__{self.defense.mode}__s{e.seed}__r{e.repetition}"

    def to_dict(self) -> Dict[str, Any]:
        return dataclasses.asdict(self)

    def config_hash(self) -> str:
        payload = self.to_dict()
        payload.pop("storage", None)  # where results go does not change the experiment
        # each engine's runtime section is irrelevant to the other engine
        payload.pop("spark" if self.experiment.engine == "sim" else "sim_timing", None)
        blob = json.dumps(payload, sort_keys=True, separators=(",", ":"))
        return hashlib.sha256(blob.encode("utf-8")).hexdigest()[:16]


# ----------------------------------------------------------------------
_NESTED = {
    "experiment": ExperimentSection,
    "workload": WorkloadSection,
    "cluster": ClusterSection,
    "attack": AttackSection,
    "defense": DefenseSection,
    "sim_timing": SimTimingSection,
    "spark": SparkSection,
    "storage": StorageSection,
    "schedule": ScheduleSection,
}


def _build(cls, data: Optional[Dict[str, Any]], path: str):
    if data is None:
        return cls()
    if not isinstance(data, dict):
        raise ConfigError(f"{path}: expected a mapping, got {type(data).__name__}")
    known = {f.name for f in dataclasses.fields(cls)}
    unknown = sorted(set(data) - known)
    if unknown:
        raise ConfigError(f"{path}: unknown key(s) {unknown}; allowed: {sorted(known)}")
    kwargs = {}
    for name, value in data.items():
        if name in _NESTED:
            kwargs[name] = _build(_NESTED[name], value, f"{path}.{name}")
        else:
            kwargs[name] = value
    return cls(**kwargs)


def _check(cond: bool, message: str) -> None:
    if not cond:
        raise ConfigError(message)


def validate(cfg: Config) -> Config:
    e, w, c, a, d = cfg.experiment, cfg.workload, cfg.cluster, cfg.attack, cfg.defense
    _check(e.engine in ENGINES, f"experiment.engine must be one of {ENGINES}")
    _check(w.partitions >= 1, "workload.partitions must be >= 1")
    _check(w.events_per_batch % w.partitions == 0,
           "workload.events_per_batch must be divisible by workload.partitions")
    _check(w.total_events % w.events_per_batch == 0,
           "workload.total_events must be a multiple of workload.events_per_batch")
    _check(w.sensor_count >= 1, "workload.sensor_count must be >= 1")
    _check(w.temp_min < w.temp_max and w.humidity_min < w.humidity_max, "workload ranges invalid")
    _check(len(c.executors) >= 1 and len(set(c.executors)) == len(c.executors),
           "cluster.executors must be a non-empty list of unique names")
    a.type = str(a.type).upper()
    _check(a.type in ATTACK_TYPES, f"attack.type must be one of {ATTACK_TYPES}")
    _check(a.variant in ATTACK_VARIANTS, f"attack.variant must be one of {ATTACK_VARIANTS}")
    _check(a.coordination in COORDINATION, f"attack.coordination must be one of {COORDINATION}")
    _check(0.0 <= a.task_probability <= 1.0, "attack.task_probability must be in [0, 1]")
    _check(0.0 <= a.intensity <= 1.0, "attack.intensity must be in [0, 1]")
    _check(a.delay_ms >= 0, "attack.delay_ms must be >= 0")
    _check(a.target_field in ("temperature", "humidity"), "attack.target_field invalid")
    unknown_exec = sorted(set(a.byzantine_executors) - set(c.executors))
    _check(not unknown_exec, f"attack.byzantine_executors not in cluster.executors: {unknown_exec}")
    if a.enabled and a.type != "NONE":
        _check(bool(a.byzantine_executors), "an enabled attack needs attack.byzantine_executors")
        if a.type in ("VALUE_CORRUPTION", "DROP_COMPUTATION", "WRONG_AGGREGATION"):
            _check(a.intensity > 0.0, f"attack.intensity must be > 0 for {a.type}")
    if a.coordination == "collude":
        _check(len(a.byzantine_executors) >= 2, "collude needs at least 2 byzantine_executors")
    s = a.schedule
    _check(s.type in SCHEDULE_TYPES, f"attack.schedule.type must be one of {SCHEDULE_TYPES}")
    _check(s.start >= 0, "attack.schedule.start must be >= 0")
    if s.type == "transient":
        _check(s.end is not None and s.end > s.start, "transient schedule needs end > start")
    if s.type == "on_off":
        _check(s.on >= 1 and s.off >= 0, "on_off schedule needs on >= 1 and off >= 0")
    _check(d.mode in DEFENSE_MODES, f"defense.mode must be one of {DEFENSE_MODES}")
    _check(d.trust_model in ("ema", "beta"), "defense.trust_model must be ema or beta")
    for name in ("init_trust", "ema_alpha_pass", "ema_alpha_fail", "beta_lambda", "p_healthy", "p_degraded",
                 "static_p", "pi_setpoint", "timeliness_beta", "timeliness_demote", "spec_quantile"):
        _check(0.0 <= getattr(d, name) <= 1.0, f"defense.{name} must be in [0, 1]")
    _check(0.0 < d.ema_alpha_pass and 0.0 < d.ema_alpha_fail, "EMA alphas must be > 0")
    _check(0.0 < d.beta_lambda, "defense.beta_lambda must be > 0")
    _check(d.beta_prior_alpha > 0 and d.beta_prior_beta > 0, "beta priors must be > 0")
    _check(0.0 < d.t_suspect < d.t_degraded < d.t_healthy <= 1.0,
           "need 0 < t_suspect < t_degraded < t_healthy <= 1")
    _check(0.0 <= d.hysteresis < d.t_healthy - d.t_degraded, "hysteresis too large")
    _check(d.k_default >= 1 and d.k_suspect >= d.k_default, "need 1 <= k_default <= k_suspect")
    _check(d.replication >= 2, "defense.replication must be >= 2")
    _check(d.readmit_passes >= 1 and d.canary_every >= 1, "readmit_passes and canary_every must be >= 1")
    _check(d.evict_after is None or d.evict_after >= 1, "evict_after must be None or >= 1")
    _check(0.0 < d.pi_u_min <= 1.0 <= d.pi_u_max, "need 0 < pi_u_min <= 1 <= pi_u_max")
    _check(d.spec_multiplier > 1.0, "spec_multiplier must be > 1")
    _check(d.fairness_window >= 1, "fairness_window must be >= 1")
    sp = cfg.spark
    _check(isinstance(sp.host_map, dict), "spark.host_map must be a mapping")
    unknown_hosts = sorted(set(sp.host_map) - set(c.executors))
    _check(not unknown_hosts, f"spark.host_map keys not in cluster.executors: {unknown_hosts}")
    hosts = list(sp.hosts(c.executors).values())
    _check(len(set(hosts)) == len(hosts), "spark: two logical executors map to the same host")
    _check(sp.locality_wait_s >= 0, "spark.locality_wait_s must be >= 0")
    _check(sp.kafka_timeout_ms > 0 and sp.rest_timeout_s > 0 and sp.startup_timeout_s > 0,
           "spark timeouts must be > 0")
    return cfg


def from_dict(data: Optional[Dict[str, Any]]) -> Config:
    return validate(_build(Config, data or {}, "config"))


def _deep_merge(base: Dict[str, Any], top: Dict[str, Any]) -> Dict[str, Any]:
    out = dict(base)
    for key, value in top.items():
        if isinstance(value, dict) and isinstance(out.get(key), dict):
            out[key] = _deep_merge(out[key], value)
        else:
            out[key] = value
    return out


def _read_yaml(path: str, depth: int = 0) -> Dict[str, Any]:
    """Read a scenario file, resolving ``include: other.yaml`` (relative path) recursively."""
    if depth > 5:
        raise ConfigError(f"{path}: include nesting too deep")
    with open(path, "r", encoding="utf-8") as f:
        data = yaml.safe_load(f) or {}
    include = data.pop("include", None)
    if include:
        base_path = os.path.join(os.path.dirname(os.path.abspath(path)), include)
        data = _deep_merge(_read_yaml(base_path, depth + 1), data)
    return data


def load_config(path: str, overrides: Optional[Dict[str, Dict[str, Any]]] = None) -> Config:
    data = _read_yaml(path)
    return from_dict(_deep_merge(data, overrides or {}))
