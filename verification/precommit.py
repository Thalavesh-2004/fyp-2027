"""Pre-commit defence pipeline: one micro-batch, end to end (the closed loop).

Per batch (mirrors what SparkEngine does inside ``foreachBatch``):

1. **Place** primaries: native placement for baselines; S_e placement (Algorithm 5)
   for trust-aware modes.
2. **Execute** primaries through the backend (speculative copies in
   ``spark_speculation``).
3. **Detect** (Algorithm 1): driver-measured latency, giving robust z, LATE
   flags and timeliness D_e; invariants; the mode's verification plan
   (invariant failures, SUSPECT primaries, sampled partitions at p_e scaled by
   the PI controller, every partition for replication, fixed p for static
   sampling).
4. **Verify** (Algorithm 2): pick verifiers, re-execute from the offset log, and
   reach a quorum decision with driver tie-break or fallback (or the driver
   alone in ``driver_verify``).
5. **Canary** quarantined executors against an authoritative result.
6. **Commit** before anything is written: failed partitions are replaced by the
   authoritative partials, then everything is merged and committed once.
7. **Learn**: trust (Algorithm 3), tiers (Algorithm 4), and the PI budget step
   for the next batch.

Unverified partitions are committed as they are. That residual risk is the
explicit security/overhead trade-off of sampling, and the oracle measures it.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Dict, List, Optional, Tuple

from core.config import Config
from core.events import Slice
from core.partials import Partials, merge_partials
from engine.backend import ExecutionBackend, WorkItem
from engine.task_fn import ROLE_CANARY, ROLE_PRIMARY, ROLE_VERIFIER, TaskOutput
from scheduler.adaptive_scheduler import AdaptiveScheduler, native_placement
from scheduler.pi_budget import PIController
from scheduler.policy import EVICTED, QUARANTINE, SUSPECT, TierPolicy
from trust.trust_registry import TrustRegistry
from verification import invariants
from verification.canonicalizer import output_hash
from verification.detector import TimelinessTracker, latency_verdicts, sampled
from verification.modes import mode_spec
from verification.verifier import INVARIANT_FAIL, PASS, Decision, Vote, decide, driver_only


@dataclass
class BatchOutcome:
    batch_id: int
    committed: Partials
    primaries: List[TaskOutput]            # the outputs whose result was a commit candidate
    speculative: List[TaskOutput]
    verifier_outputs: List[TaskOutput]
    canary_outputs: List[TaskOutput]
    driver_outputs: List[TaskOutput]
    decisions: Dict[int, Decision]
    verified_by_sensor: Dict[str, int]
    recovered_by_sensor: Dict[str, int]
    latency_ms: float
    compute_ms: float
    verify_ms: float
    commit_ms: float
    records: int
    records_reexecuted: int
    rows: Dict[str, List[Dict]] = field(default_factory=dict)


class DefensePipeline:
    def __init__(self, cfg: Config, backend: ExecutionBackend, run_id: str, enforcer=None):
        self.cfg = cfg
        self.enforcer = enforcer
        self.d = cfg.defense
        self.spec = mode_spec(cfg.defense)
        self.backend = backend
        self.run_id = run_id
        self.seed = cfg.seed
        self.executors = list(cfg.cluster.executors)
        self.scheduler = AdaptiveScheduler(self.executors, self.d, self.seed)
        self.timeliness = TimelinessTracker(self.executors, self.d.timeliness_beta)
        self.slow: Dict[str, bool] = {e: False for e in self.executors}
        self.trust: Optional[TrustRegistry] = None
        self.policy: Optional[TierPolicy] = None
        if self.spec.has_trust:
            self.trust = TrustRegistry(self.executors, self.spec.trust_model, self.d)
            self.policy = TierPolicy(self.executors, self.d, {e: self.trust.trust(e) for e in self.executors})
        self.pi: Optional[PIController] = None
        if self.spec.verify == "adaptive" and self.d.pi_enabled:
            self.pi = PIController(self.d.pi_setpoint, self.d.pi_kp, self.d.pi_ki, self.d.pi_u_min, self.d.pi_u_max)
        self.budget_scale = 1.0

    # ------------------------------------------------------------------ helpers
    def _trust(self, e: str) -> float:
        return self.trust.trust(e) if self.trust else 1.0

    def _tier(self, e: str) -> str:
        return self.policy.tier(e) if self.policy else "HEALTHY"

    def _can_run(self, e: str) -> bool:
        return self.policy.can_run_primary(e) if self.policy else True

    def _usable(self, e: str) -> bool:
        return self._tier(e) != EVICTED

    def _hash(self, batch_id: int, o: TaskOutput) -> str:
        return output_hash(batch_id, o.spec.slice, o.partials)

    def _valid(self, o: TaskOutput) -> bool:
        return not invariants.check(o.partials, o.spec.slice, self.cfg.workload)

    # ------------------------------------------------------------------ main
    def process_batch(self, batch_id: int, slices: List[Slice]) -> BatchOutcome:
        rows: Dict[str, List[Dict]] = {"verification_events": [], "verification_votes": [],
                                       "trust_history": [], "scheduler_events": [], "pi_controller_log": []}
        # 1. placement
        if self.spec.adaptive_placement:
            assignment, scores = self.scheduler.assign_primaries(
                batch_id, slices, self._trust, lambda e: self.timeliness.d[e], self._can_run, self._usable)
        else:
            assignment, scores = native_placement(self.executors, batch_id, slices), {}

        # 2. execute primaries
        items = [WorkItem(s, e, ROLE_PRIMARY) for s, e in assignment]
        speculation = self.d if self.spec.speculation else None
        primaries, speculative, compute_ms = self.backend.run_primaries(batch_id, items, speculation)
        by_part: Dict[int, TaskOutput] = {o.spec.slice.partition: o for o in primaries}
        hashes = {p: self._hash(batch_id, o) for p, o in by_part.items()}

        # 3a. latency drift (timeliness, never integrity)
        verdicts = latency_verdicts([o.duration_ms for o in primaries], self.d)
        observed = set()
        for o, v in zip(primaries, verdicts):
            o.extra["latency_z"], o.extra["late"] = v.z, v.late
            self.timeliness.observe(o.executor_id, v)
            observed.add(o.executor_id)
            if v.late:
                rows["verification_events"].append(self._event(batch_id, o, "timing", "LATE",
                                                                f"z={v.z:.1f}", hashes[o.spec.slice.partition]))
        for e in self.executors:
            if e not in observed:
                self.timeliness.idle(e)
            slow_now = self.timeliness.d[e] >= self.d.timeliness_demote
            if slow_now != self.slow[e] and self.spec.adaptive_placement:
                rows["scheduler_events"].append({"run_id": self.run_id, "batch_id": batch_id, "executor_id": e,
                                                 "action": "DEMOTE" if slow_now else "PROMOTE",
                                                 "reason": f"timeliness D={self.timeliness.d[e]:.2f}"})
            self.slow[e] = slow_now

        # 3b. invariants and the verification plan: partition -> (trigger, k)
        valid = {p: (self._valid(o) if self.spec.invariants else True) for p, o in by_part.items()}
        plan: Dict[int, Tuple[str, int]] = {}
        for p, o in sorted(by_part.items()):
            e = o.executor_id
            if self.spec.verify == "none":
                continue
            if not valid[p]:
                plan[p] = ("invariant", self.d.k_suspect)
            elif self.spec.verify == "full":
                plan[p] = ("replication", self.d.replication - 1)
            elif self.spec.verify == "static":
                if sampled(self.d.static_p, self.seed, batch_id, p):
                    plan[p] = ("sampled", 1)
            elif self.spec.verify == "adaptive":
                if self._tier(e) in (SUSPECT, QUARANTINE) or not self._can_run(e):
                    plan[p] = ("suspect", self.d.k_suspect)
                elif sampled(self.policy.sampling_p(e, self.budget_scale), self.seed, batch_id, p):
                    plan[p] = ("sampled", self.policy.k(e))

        # 4. verify
        verifier_outputs: List[TaskOutput] = []
        driver_outputs: List[TaskOutput] = []
        driver_ms = 0.0
        verify_ms = 0.0
        votes_by_part: Dict[int, List[TaskOutput]] = {}
        if plan and not self.spec.driver_only:
            verify_load: Dict[str, int] = {}
            requests: List[WorkItem] = []
            for p, (_, k) in sorted(plan.items()):
                primary = by_part[p]
                chosen = self.scheduler.select_verifiers(
                    batch_id, primary.spec.slice, k, exclude=[primary.executor_id],
                    can_verify=(self.policy.can_verify if self.policy else self._usable),
                    trust=self._trust, verify_load=verify_load, trust_aware=self.spec.has_trust,
                    drift=lambda e: self.timeliness.d[e])
                requests.extend(WorkItem(primary.spec.slice, e, ROLE_VERIFIER, i + 1) for i, e in enumerate(chosen))
            verifier_outputs, verify_ms = self.backend.run_tasks(batch_id, requests)
            for o in verifier_outputs:
                votes_by_part.setdefault(o.spec.slice.partition, []).append(o)

        sampled_reexec = sum(o.input_count for o in verifier_outputs
                             if plan[o.spec.slice.partition][0] == "sampled")
        decisions: Dict[int, Decision] = {}
        for p, (trigger, k) in sorted(plan.items()):
            primary = by_part[p]

            def driver_fn(s=primary.spec.slice, trig=trigger):
                nonlocal driver_ms, sampled_reexec
                out, ms = self.backend.driver_recompute(batch_id, s)
                driver_ms += ms
                driver_outputs.append(out)
                if trig == "sampled":
                    sampled_reexec += out.input_count
                return self._hash(batch_id, out), out.partials

            if self.spec.driver_only:
                dec = driver_only(primary.executor_id, hashes[p], primary.partials, valid[p], driver_fn)
            else:
                votes = []
                for vo in votes_by_part.get(p, []):
                    eligible = vo.executor_id != primary.executor_id and (
                        self.policy.can_verify(vo.executor_id) if self.policy else True)
                    vote = Vote(vo.executor_id, self._hash(batch_id, vo), vo.partials, eligible, self._valid(vo))
                    votes.append(vote)
                dec = decide(primary.executor_id, hashes[p], primary.partials, valid[p], votes, k, driver_fn)
                counted = set(dec.counted)
                for v in votes:
                    rows["verification_votes"].append({
                        "run_id": self.run_id, "batch_id": batch_id, "partition_id": p,
                        "verifier_executor": v.executor_id, "output_hash": v.output_hash,
                        "eligible": v.eligible and v.valid, "counted": v.executor_id in counted})
            decisions[p] = dec
            ev = self._event(batch_id, primary, trigger, dec.verdict, dec.reason, hashes[p])
            ev.update({"k_requested": dec.k_requested, "k_obtained": dec.k_obtained,
                       "driver_fallback": dec.driver_used, "recovered": dec.recovered,
                       "agreed_hash": dec.authoritative_hash})
            rows["verification_events"].append(ev)

        # 5. canaries for quarantined executors (asynchronous: off the commit path)
        canary_outputs: List[TaskOutput] = []
        canary_results: Dict[str, bool] = {}
        if self.policy:
            due = [e for e in self.executors if self.policy.needs_canary(e, batch_id)]
            if due:
                reference: Dict[int, Tuple[str, Slice]] = {
                    p: (dec.authoritative_hash, by_part[p].spec.slice) for p, dec in decisions.items()}
                if not reference:  # nothing verified this batch: the driver establishes one reference
                    s0 = by_part[min(by_part)].spec.slice
                    out, ms = self.backend.driver_recompute(batch_id, s0)
                    driver_outputs.append(out)
                    reference[s0.partition] = (self._hash(batch_id, out), s0)
                parts = sorted(reference)
                canary_items = [WorkItem(reference[parts[i % len(parts)]][1], e, ROLE_CANARY)
                                for i, e in enumerate(due)]
                canary_outputs, _ = self.backend.run_tasks(batch_id, canary_items)
                for o in canary_outputs:
                    ref_hash = reference[o.spec.slice.partition][0]
                    canary_results[o.executor_id] = self._hash(batch_id, o) == ref_hash and self._valid(o)

        # 6. pre-commit recovery and merge
        final: Dict[int, Partials] = {}
        verified_by_sensor: Dict[str, int] = {}
        recovered_by_sensor: Dict[str, int] = {}
        for p, o in by_part.items():
            dec = decisions.get(p)
            final[p] = dec.authoritative_partials if dec else o.partials
            if dec:
                for sid in final[p]:
                    verified_by_sensor[sid] = verified_by_sensor.get(sid, 0) + 1
                    if dec.recovered:
                        recovered_by_sensor[sid] = recovered_by_sensor.get(sid, 0) + 1
        committed = merge_partials(final[p] for p in sorted(final))

        # 7. learn: trust, tiers, PI
        if self.trust:
            for dec in decisions.values():
                for e, ok in sorted(dec.observations.items()):
                    if e in self.trust.state:
                        self.trust.observe(e, ok)
            for e, ok in sorted(canary_results.items()):
                self.trust.observe(e, ok)
            evicted: List[str] = []
            for e in self.executors:
                for action, reason in self.policy.update(e, self.trust.trust(e), canary_results.get(e)):
                    rows["scheduler_events"].append({"run_id": self.run_id, "batch_id": batch_id,
                                                     "executor_id": e, "action": action, "reason": reason})
                    if action == "EVICT":
                        evicted.append(e)
            if evicted and self.enforcer is not None:
                enforcement = self.enforcer.evict(batch_id, evicted)
                if enforcement:
                    rows["enforcement_events"] = enforcement

        records = sum(o.input_count for o in primaries)
        reexec = (sum(o.input_count for o in verifier_outputs) + sum(o.input_count for o in driver_outputs)
                  + sum(o.input_count for o in canary_outputs) + sum(o.input_count for o in speculative))
        if self.pi:
            step = self.pi.step(sampled_reexec / records if records else 0.0)
            self.budget_scale = step.output_scale
            rows["pi_controller_log"].append({"run_id": self.run_id, "batch_id": batch_id,
                                              "setpoint": step.setpoint, "measured": step.measured,
                                              "error": step.error, "integral": step.integral,
                                              "output_scale": step.output_scale})
        if self.trust:
            for e in self.executors:
                st = self.trust.state[e]
                rows["trust_history"].append({
                    "run_id": self.run_id, "batch_id": batch_id, "executor_id": e, "model": self.trust.model,
                    "trust": st.trust, "alpha": st.alpha if self.trust.model == "beta" else None,
                    "beta": st.beta if self.trust.model == "beta" else None,
                    "timeliness_d": self.timeliness.d[e], "latency_z": self.timeliness.last_z[e],
                    "tier": self._tier(e),
                    "sampling_p": self.policy.sampling_p(e, self.budget_scale) if self._can_run(e) else 0.0,
                    "priority_score": scores.get(e)})

        commit_ms = self.cfg.sim_timing.driver_commit_ms if self.backend.timing_kind == "modeled" else 0.0
        verify_total = verify_ms + driver_ms
        return BatchOutcome(
            batch_id=batch_id, committed=committed, primaries=primaries, speculative=speculative,
            verifier_outputs=verifier_outputs, canary_outputs=canary_outputs, driver_outputs=driver_outputs,
            decisions=decisions, verified_by_sensor=verified_by_sensor, recovered_by_sensor=recovered_by_sensor,
            latency_ms=compute_ms + verify_total + commit_ms, compute_ms=compute_ms, verify_ms=verify_total,
            commit_ms=commit_ms, records=records, records_reexecuted=reexec, rows=rows)

    def _event(self, batch_id: int, o: TaskOutput, trigger: str, verdict: str, reason: str, h: str) -> Dict:
        return {"run_id": self.run_id, "batch_id": batch_id, "partition_id": o.spec.slice.partition,
                "primary_executor": o.executor_id, "trigger": trigger, "verdict": verdict, "reason": reason,
                "k_requested": None, "k_obtained": None, "driver_fallback": False, "recovered": False,
                "primary_hash": h, "agreed_hash": None, "verify_ms": None}
