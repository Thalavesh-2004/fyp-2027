"""What every engine records the same way: run row, task rows, oracle evaluation, sink.

SimEngine and SparkEngine differ only in *how* a micro-batch is executed (the
``ExecutionBackend``) and how batches are triggered (a loop versus Structured
Streaming ``foreachBatch``). Everything recorded about a run is defined once,
here, so the two engines' rows are directly comparable (Stage 2.3 parity).

The ground-truth oracle reads the deterministic event log on the driver. It is
evaluation-only: the control plane never sees its labels.
"""
from __future__ import annotations

import json
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Dict, List, Optional, Tuple

import yaml

from attacks.model import AttackModel
from core.config import Config
from core.partials import Partials, SensorPartial, merge_partials
from core.provenance import git_commit, utc_now
from engine.sink import IdempotentSink
from engine.task_fn import TaskOutput
from ground_truth import oracle
from producer.event_log import EventLog, batch_slices
from producer.generator import generate_events
from storage.repository import Repository
from verification.canonicalizer import output_hash
from verification.modes import mode_spec
from verification.precommit import BatchOutcome

ROW_TABLES = ("batches", "tasks", "committed_outputs", "oracle_eval", "verification_events",
              "verification_votes", "trust_history", "scheduler_events", "pi_controller_log")


@dataclass
class RunResult:
    run_id: str
    summary: Dict
    output_dir: Path


class BaseEngine:
    engine_name = "base"
    timing_kind = "modeled"

    def __init__(self, cfg: Config, repo: Optional[Repository] = None):
        if cfg.experiment.engine != self.engine_name:
            raise ValueError(f"{type(self).__name__} requires experiment.engine == '{self.engine_name}'")
        self.cfg = cfg
        self.spec = mode_spec(cfg.defense)
        self.repo = repo or Repository(cfg.storage.resolved_db_path())
        self.executors: List[str] = list(cfg.cluster.executors)
        self.attack = AttackModel(cfg.attack, cfg.workload, cfg.seed)
        self.events = generate_events(cfg.workload, cfg.seed)
        self.log = EventLog(self.events, cfg.workload.partitions)
        self.run_id = cfg.run_id
        self.output_dir = Path(cfg.storage.resolved_output_dir()) / self.run_id
        self._expected_cache: Dict[Tuple[int, int, int], Dict] = {}

    # ------------------------------------------------------------------ run lifecycle
    def _begin(self) -> Tuple[IdempotentSink, Dict[str, List[Dict]]]:
        cfg = self.cfg
        self.output_dir.mkdir(parents=True, exist_ok=True)
        (self.output_dir / "config.yaml").write_text(yaml.safe_dump(cfg.to_dict(), sort_keys=False),
                                                     encoding="utf-8")
        a = cfg.attack
        self.repo.begin_run({
            "run_id": self.run_id, "experiment_id": cfg.experiment.id, "name": cfg.experiment.name,
            "engine": self.engine_name, "defense_mode": cfg.defense.mode, "trust_model": self.spec.trust_model,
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
        return IdempotentSink(self.output_dir / "sink.jsonl"), {t: [] for t in ROW_TABLES}

    def _finish(self, rows: Dict[str, List[Dict]]) -> RunResult:
        rows["oracle_eval"].extend(self._final_eval(rows["committed_outputs"]))
        self.repo.insert_many(rows)
        self.repo.finish_run(self.run_id, utc_now(), "completed")
        from analysis.metrics import summarize_run  # local import: analysis depends on storage only
        summary = summarize_run(self.repo, self.run_id)
        (self.output_dir / "metrics.json").write_text(json.dumps(summary, indent=2, sort_keys=True),
                                                      encoding="utf-8")
        return RunResult(self.run_id, summary, self.output_dir)

    def _fail(self) -> None:
        self.repo.finish_run(self.run_id, utc_now(), "failed")

    # ------------------------------------------------------------------ evaluation-side bookkeeping
    def _expected(self, o: TaskOutput) -> Dict:
        key = (o.spec.slice.partition, o.spec.slice.offset_start, o.spec.slice.offset_end)
        if key not in self._expected_cache:
            self._expected_cache[key] = oracle.expected_stats(self.log.read(o.spec.slice))
        return self._expected_cache[key]

    def _task_row(self, batch_id: int, o: TaskOutput) -> Dict:
        no_output = bool(o.extra.get("no_output"))  # a Spark attempt whose result Spark discarded
        actual = {k: v.to_dict() for k, v in o.partials.items()}
        return {
            "run_id": self.run_id, "batch_id": batch_id, "partition_id": o.spec.slice.partition,
            "role": o.spec.role, "replica": o.spec.replica, "executor_id": o.executor_id,
            "host": o.extra.get("host"),
            "offset_start": o.spec.slice.offset_start, "offset_end": o.spec.slice.offset_end,
            "input_count": o.input_count, "processed_count": o.processed_count,
            "duration_ms": o.duration_ms,
            "output_hash": None if no_output else output_hash(batch_id, o.spec.slice, o.partials),
            "attack_active": o.attack_active, "attack_type": o.attack_type,
            "records_modified": o.records_modified, "records_dropped": o.records_dropped,
            "partials_forged": o.partials_forged, "injected_delay_ms": o.injected_delay_ms,
            "tampered": None if no_output else not oracle.is_correct(actual, self._expected(o)),
            "delayed": o.injected_delay_ms > 0,
        }

    def _record(self, out: BatchOutcome, sink: IdempotentSink, rows: Dict[str, List[Dict]]) -> None:
        b = out.batch_id
        t0 = time.perf_counter()
        committed = sink.commit(self.run_id, b, out.committed, out.verified_by_sensor, out.recovered_by_sensor)
        if self.timing_kind == "measured":  # SimEngine keeps its modeled commit cost
            out.commit_ms = (time.perf_counter() - t0) * 1000.0
            out.latency_ms = out.compute_ms + out.verify_ms + out.commit_ms
        rows["batches"].append({
            "run_id": self.run_id, "batch_id": b, "n_events": out.records, "latency_ms": out.latency_ms,
            "compute_ms": out.compute_ms, "verify_ms": out.verify_ms, "commit_ms": out.commit_ms,
            "tasks_primary": len(out.primaries),
            "tasks_verify": len(out.verifier_outputs) + len(out.driver_outputs) + len(out.canary_outputs),
            "records_reexecuted": out.records_reexecuted,
        })
        written = set()  # a winning speculative copy is both a primary output and a speculative attempt
        for group in (out.primaries, out.speculative, out.verifier_outputs, out.canary_outputs, out.driver_outputs):
            for o in group:
                if id(o) not in written:
                    written.add(id(o))
                    rows["tasks"].append(self._task_row(b, o))
        for table, extra in out.rows.items():
            rows.setdefault(table, []).extend(extra)
        rows["committed_outputs"].extend(committed)
        records = [r for s in batch_slices(self.cfg.workload, b) for r in self.log.read(s)]
        rows["oracle_eval"].extend(self._eval_rows(b, out.committed, oracle.expected_stats(records)))

    def _final_eval(self, committed_rows: List[Dict]) -> List[Dict]:
        """Run-level correctness per sensor (stored as ``oracle_eval.batch_id = -1``)."""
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
