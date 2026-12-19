"""SimEngine: deterministic micro-batch engine over N logical executors.

**This is a simulation**, and every result it produces is labelled
``timing_kind = 'modeled'``.

* Input comes from an ``EventLog`` with Kafka semantics (partition / offset
  slices). Batches are identical to Spark's Kafka source with
  ``maxOffsetsPerTrigger = events_per_batch`` on a pre-loaded topic.
* Tasks run the same ``engine.task_fn.execute_task`` as Spark executors.
* Latency comes from a deterministic cost model (``sim_timing``), not wall
  clock: executors run in parallel, tasks on one executor run sequentially,
  and an injected DELAY adds its full delay. Measured latency comes only from
  SparkEngine.
* Placement in ``none`` mode follows a native-scheduler model: partition ``p`` of
  batch ``b`` runs on ``executors[(p + b) % N]`` (every executor touches every
  partition over time, as with Spark's locality-free scheduling).

Stage 0.5 implements defence mode ``none`` only. The control plane plugs in
through ``process_batch`` in Stage 1; any other mode is refused, never silently
replaced.
"""
from __future__ import annotations

import json
import logging
from dataclasses import dataclass
from pathlib import Path
from typing import Dict, List, Optional

import yaml

from attacks.model import AttackModel
from core.config import Config
from core.events import Slice
from core.partials import Partials, merge_partials
from core.provenance import git_commit, utc_now
from engine.sink import IdempotentSink
from engine.task_fn import ROLE_PRIMARY, TaskOutput, TaskSpec, execute_task
from ground_truth import oracle
from producer.event_log import EventLog, batch_slices
from producer.generator import generate_events
from storage.repository import Repository
from verification.canonicalizer import output_hash

log = logging.getLogger(__name__)

IMPLEMENTED_MODES = ("none",)


@dataclass
class RunResult:
    run_id: str
    summary: Dict
    output_dir: Path


class SimEngine:
    timing_kind = "modeled"

    def __init__(self, cfg: Config, repo: Optional[Repository] = None):
        if cfg.experiment.engine != "sim":
            raise ValueError("SimEngine requires experiment.engine == 'sim'")
        if cfg.defense.mode not in IMPLEMENTED_MODES:
            raise NotImplementedError(
                f"defense.mode '{cfg.defense.mode}' is not implemented yet (Stage 0.5 supports {IMPLEMENTED_MODES})")
        self.cfg = cfg
        self.repo = repo or Repository(cfg.storage.resolved_db_path())
        self.executors: List[str] = list(cfg.cluster.executors)
        self.attack = AttackModel(cfg.attack, cfg.workload, cfg.seed)
        self.log = EventLog(generate_events(cfg.workload, cfg.seed), cfg.workload.partitions)
        self.run_id = cfg.run_id
        self.output_dir = Path(cfg.storage.resolved_output_dir()) / self.run_id

    # ------------------------------------------------------------------
    def placement(self, batch_id: int, s: Slice) -> str:
        return self.executors[(s.partition + batch_id) % len(self.executors)]

    def _task_cost_ms(self, out: TaskOutput) -> float:
        t = self.cfg.sim_timing
        return t.task_overhead_ms + t.per_record_us * out.input_count / 1000.0 + out.injected_delay_ms

    def run_primary(self, batch_id: int, s: Slice, executor_id: str) -> TaskOutput:
        spec = TaskSpec(batch_id=batch_id, slice=s, role=ROLE_PRIMARY)
        out = execute_task(spec, self.log.read(s), executor_id, self.attack, sleep=None)
        out.duration_ms = self._task_cost_ms(out)
        return out

    # ------------------------------------------------------------------
    def run(self) -> RunResult:
        cfg = self.cfg
        self.output_dir.mkdir(parents=True, exist_ok=True)
        (self.output_dir / "config.yaml").write_text(yaml.safe_dump(cfg.to_dict(), sort_keys=False),
                                                     encoding="utf-8")
        a = cfg.attack
        self.repo.begin_run({
            "run_id": self.run_id, "experiment_id": cfg.experiment.id, "name": cfg.experiment.name,
            "engine": "sim", "defense_mode": cfg.defense.mode, "trust_model": None,
            "seed": cfg.seed, "repetition": cfg.experiment.repetition, "git_commit": git_commit(),
            "config_hash": cfg.config_hash(), "config_json": json.dumps(cfg.to_dict(), sort_keys=True),
            "n_executors": len(self.executors), "n_partitions": cfg.workload.partitions,
            "total_events": cfg.workload.total_events, "events_per_batch": cfg.workload.events_per_batch,
            "num_batches": cfg.num_batches, "attack_type": self.attack.type, "attack_variant": a.variant,
            "attack_intensity": a.intensity, "byzantine_executors": sorted(a.byzantine_executors),
            "coordination": a.coordination, "schedule_type": a.schedule.type,
            "timing_kind": self.timing_kind, "started_at": utc_now(), "completed_at": None,
            "status": "running",
        })
        sink = IdempotentSink(self.output_dir / "sink.jsonl")
        rows: Dict[str, List[Dict]] = {"batches": [], "tasks": [], "committed_outputs": [], "oracle_eval": []}
        try:
            for batch_id in range(cfg.num_batches):
                self._run_batch(batch_id, sink, rows)
            rows["oracle_eval"].extend(self._final_eval(rows["committed_outputs"]))
            self.repo.insert_many(rows)
            self.repo.finish_run(self.run_id, utc_now(), "completed")
        except Exception:
            self.repo.finish_run(self.run_id, utc_now(), "failed")
            raise

        from analysis.metrics import summarize_run  # local import: analysis depends on storage only
        summary = summarize_run(self.repo, self.run_id)
        (self.output_dir / "metrics.json").write_text(json.dumps(summary, indent=2, sort_keys=True),
                                                      encoding="utf-8")
        return RunResult(self.run_id, summary, self.output_dir)

    # ------------------------------------------------------------------
    def _final_eval(self, committed_rows: List[Dict]) -> List[Dict]:
        """Run-level correctness per sensor (stored as ``oracle_eval.batch_id = -1``)."""
        from core.partials import SensorPartial

        committed = merge_partials(
            {r["sensor_id"]: SensorPartial(**{k: r[k] for k in SensorPartial.__dataclass_fields__})}
            for r in committed_rows)
        records = [r for b in range(self.cfg.num_batches)
                   for s in batch_slices(self.cfg.workload, b) for r in self.log.read(s)]
        return self._eval_rows(-1, committed, oracle.expected_stats(records))

    def _eval_rows(self, batch_id: int, committed: Partials, expected: Dict) -> List[Dict]:
        committed_dicts = {k: v.to_dict() for k, v in committed.items()}
        out = []
        for sensor_id in sorted(set(expected) | set(committed_dicts)):
            exp = expected.get(sensor_id)
            act = committed_dicts.get(sensor_id)
            bad = oracle.diff({sensor_id: act} if act else {}, {sensor_id: exp} if exp else {})
            out.append({
                "run_id": self.run_id, "batch_id": batch_id, "sensor_id": sensor_id,
                "correct": not bad, "bad_fields": ",".join(f for _, f in bad) or None,
                "expected_avg_temp": round(exp["t_sum"] / exp["count"] / 100, 2) if exp else None,
                "committed_avg_temp": committed[sensor_id].avg_temperature if act else None,
            })
        return out

    def _run_batch(self, batch_id: int, sink: IdempotentSink, rows: Dict[str, List[Dict]]) -> None:
        slices = batch_slices(self.cfg.workload, batch_id)
        outputs: List[TaskOutput] = [self.run_primary(batch_id, s, self.placement(batch_id, s)) for s in slices]

        # Defence mode "none": Spark marks every task SUCCESS and commits it unverified.
        committed: Partials = merge_partials(o.partials for o in outputs)

        # Modeled latency: parallel executors, sequential tasks per executor.
        per_executor: Dict[str, float] = {}
        for o in outputs:
            per_executor[o.executor_id] = per_executor.get(o.executor_id, 0.0) + o.duration_ms
        compute_ms = max(per_executor.values()) if per_executor else 0.0
        commit_ms = self.cfg.sim_timing.driver_commit_ms
        rows["batches"].append({
            "run_id": self.run_id, "batch_id": batch_id, "n_events": sum(o.input_count for o in outputs),
            "latency_ms": compute_ms + commit_ms, "compute_ms": compute_ms, "verify_ms": 0.0,
            "commit_ms": commit_ms, "tasks_primary": len(outputs), "tasks_verify": 0, "records_reexecuted": 0,
        })

        for o in outputs:
            expected = oracle.expected_stats(self.log.read(o.spec.slice))
            actual = {k: v.to_dict() for k, v in o.partials.items()}
            rows["tasks"].append({
                "run_id": self.run_id, "batch_id": batch_id, "partition_id": o.spec.slice.partition,
                "role": o.spec.role, "replica": o.spec.replica, "executor_id": o.executor_id, "host": None,
                "offset_start": o.spec.slice.offset_start, "offset_end": o.spec.slice.offset_end,
                "input_count": o.input_count, "processed_count": o.processed_count,
                "duration_ms": o.duration_ms, "output_hash": output_hash(batch_id, o.spec.slice, o.partials),
                "attack_active": o.attack_active, "attack_type": o.attack_type,
                "records_modified": o.records_modified, "records_dropped": o.records_dropped,
                "partials_forged": o.partials_forged, "injected_delay_ms": o.injected_delay_ms,
                "tampered": not oracle.is_correct(actual, expected), "delayed": o.injected_delay_ms > 0,
            })

        rows["committed_outputs"].extend(
            sink.commit(self.run_id, batch_id, committed, verified={}, recovered={}))

        batch_records = [r for s in slices for r in self.log.read(s)]
        rows["oracle_eval"].extend(self._eval_rows(batch_id, committed, oracle.expected_stats(batch_records)))
