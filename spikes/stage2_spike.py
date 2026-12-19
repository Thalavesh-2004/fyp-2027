"""Stage 2.0 feasibility spike (not part of the engine; nothing here is a benchmark).

Run inside the `spark-driver` container:
    spark-submit spikes/stage2_spike.py --topology 6x1

Checks
  (a) kill:     sc.killExecutor in standalone mode (dynamic allocation off): returns
                True, REST drops the executor, the master does not relaunch it, no task
                lands on it in the next 10 jobs, requestExecutors restores capacity.
  (b) binding:  REST /stages/{id}/{attempt}/taskList binds every task (by taskId) to the
                executorId/host that the task itself reports from inside the executor.
  (c) spread:   sc.parallelize(n tasks) lands on n distinct executors (locality.wait=0).
  (d) kafka:    executors re-read Kafka offset slices with kafka-python and produce the
                same partial hashes as the driver-side EventLog.
  (e) granularity: executor id vs worker host when executors share a worker.
"""
from __future__ import annotations

import argparse
import collections
import io
import json
import os
import socket
import sys
import time
import zipfile

import requests
from pyspark import SparkConf, SparkContext, TaskContext

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, REPO)

from core.config import WorkloadSection  # noqa: E402
from core.events import Record, Slice  # noqa: E402
from engine.task_fn import TaskSpec, execute_task  # noqa: E402
from producer.event_log import EventLog, batch_slices  # noqa: E402
from producer.generator import generate_events  # noqa: E402
from producer.kafka_publisher import publish, recreate_topic  # noqa: E402
from verification.canonicalizer import output_hash  # noqa: E402

BOOTSTRAP = "kafka:9092"
TOPIC = "spike-events"
MASTER_UI = "http://spark-master:8080"
UI = "http://localhost:4040"
PACKAGES = ("core", "producer", "engine", "attacks", "verification", "ground_truth")


# --------------------------------------------------------------------------- helpers
def ship_code(sc: SparkContext) -> None:
    path = "/tmp/fyp_code.zip"
    with zipfile.ZipFile(path, "w") as zf:
        for pkg in PACKAGES:
            for root, _, files in os.walk(os.path.join(REPO, pkg)):
                for f in files:
                    if f.endswith(".py"):
                        full = os.path.join(root, f)
                        zf.write(full, os.path.relpath(full, REPO))
    sc.addPyFile(path)


def whoami() -> dict:
    tc = TaskContext.get()
    host = socket.gethostname()
    return {
        "task_id": tc.taskAttemptId(), "index": tc.partitionId(), "stage": tc.stageId(),
        "attempt": tc.attemptNumber(), "host": host,
        "ip": socket.gethostbyname(host), "cwd_exec": os.path.basename(os.getcwd()),
        "pid": os.getpid(),
    }


class Rest:
    def __init__(self, sc: SparkContext):
        self.app = sc.applicationId

    def get(self, path: str):
        r = requests.get(f"{UI}/api/v1/applications/{self.app}{path}", timeout=10)
        r.raise_for_status()
        return r.json()

    def active_executors(self) -> dict:
        return {e["id"]: e["hostPort"].rsplit(":", 1)[0] for e in self.get("/executors")
                if e["id"] != "driver" and e.get("isActive", True)}

    def task_list(self, stage: int, attempt: int, expect: int, timeout_s: float = 15.0) -> list:
        deadline = time.time() + timeout_s
        while True:
            tasks = self.get(f"/stages/{stage}/{attempt}/taskList?length=10000")
            done = [t for t in tasks if t.get("status") == "SUCCESS"]
            if len(done) >= expect or time.time() > deadline:
                return tasks
            time.sleep(0.2)


def run_job(sc: SparkContext, rest: Rest, group: str, items: list, fn) -> tuple:
    """Run one task per item; return (task results, REST rows keyed by taskId, wall ms)."""
    sc.setJobGroup(group, group)
    t0 = time.time()
    out = sc.parallelize(items, len(items)).mapPartitions(fn).collect()
    wall = (time.time() - t0) * 1000.0
    rows = {}
    for job_id in sc.statusTracker().getJobIdsForGroup(group):
        for stage in sc.statusTracker().getJobInfo(job_id).stageIds:
            info = sc.statusTracker().getStageInfo(stage)
            for t in rest.task_list(stage, info.currentAttemptId, len(items)):
                rows[t["taskId"]] = t
    return out, rows, wall


def wait_for_executors(rest: Rest, n: int, timeout_s: float = 90.0) -> dict:
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        ex = rest.active_executors()
        if len(ex) >= n:
            return ex
        time.sleep(1.0)
    raise RuntimeError(f"only {len(rest.active_executors())} executors registered, expected {n}")


def master_state() -> dict:
    return requests.get(f"{MASTER_UI}/json/", timeout=10).json()


# --------------------------------------------------------------------------- task bodies
def probe_task(sleep_ms: int):
    def fn(it):
        for _ in it:
            pass
        if sleep_ms:
            time.sleep(sleep_ms / 1000.0)
        yield whoami()
    return fn


def kafka_reread_task(bootstrap: str, topic: str):
    def fn(it):
        from kafka import KafkaConsumer, TopicPartition
        from core.events import Record as R, Slice as S
        from engine.task_fn import TaskSpec as TS, execute_task as run
        from verification.canonicalizer import output_hash as oh

        for batch_id, part, start, end in it:
            t0 = time.time()
            consumer = KafkaConsumer(bootstrap_servers=bootstrap, group_id=None,
                                     enable_auto_commit=False, auto_offset_reset="none",
                                     consumer_timeout_ms=10_000)
            tp = TopicPartition(topic, part)
            consumer.assign([tp])
            consumer.seek(tp, start)
            records = []
            for msg in consumer:
                if msg.offset >= end:
                    break
                records.append(R.from_message(msg.partition, msg.offset, msg.value))
                if msg.offset == end - 1:
                    break
            consumer.close()
            read_ms = (time.time() - t0) * 1000.0
            s = S(part, start, end)
            out = run(TS(batch_id, s, "verifier"), records, "probe")
            res = whoami()
            res.update(batch_id=batch_id, partition=part, records=len(records),
                       contiguous=[r.offset for r in records] == list(range(start, end)),
                       hash=oh(batch_id, s, out.partials), read_ms=round(read_ms, 1))
            yield res
    return fn


# --------------------------------------------------------------------------- checks
def check_binding(results: list, rows: dict) -> dict:
    mismatches, checked = [], 0
    for r in results:
        row = rows.get(r["task_id"])
        checked += 1
        if row is None:
            mismatches.append({"task_id": r["task_id"], "why": "missing in REST"})
            continue
        host_ok = row["host"] in (r["host"], r["ip"])
        id_ok = row["executorId"] == r["cwd_exec"]
        if not (host_ok and id_ok and row["index"] == r["index"]):
            mismatches.append({"task_id": r["task_id"], "rest": [row["executorId"], row["host"]],
                               "self": [r["cwd_exec"], r["host"], r["ip"]]})
    return {"tasks_checked": checked, "mismatches": mismatches[:10], "n_mismatch": len(mismatches),
            "pass": checked > 0 and not mismatches}


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--topology", required=True, help="label, e.g. 6x1 or 3x2")
    ap.add_argument("--executors", type=int, default=6)
    ap.add_argument("--victim-host", default="spark-worker-3")
    args = ap.parse_args()

    conf = (SparkConf().setAppName(f"stage2-spike-{args.topology}")
            .set("spark.driver.host", "spark-driver").set("spark.driver.bindAddress", "0.0.0.0")
            .set("spark.dynamicAllocation.enabled", "false").set("spark.locality.wait", "0s")
            .set("spark.executor.cores", "1").set("spark.task.maxFailures", "1"))
    sc = SparkContext(conf=conf)
    sc.setLogLevel("WARN")
    ship_code(sc)
    rest = Rest(sc)
    report: dict = {"topology": args.topology, "spark": sc.version, "python": sys.version.split()[0],
                    "app": sc.applicationId}

    execs = wait_for_executors(rest, args.executors)
    report["executors_at_start"] = execs

    # warm-up so every executor has a Python worker (first-task latency is not a spread issue)
    run_job(sc, rest, "warmup", list(range(args.executors * 2)), probe_task(200))

    # ---------------------------------------------------------------- (b) + (c)
    spread, all_results, all_rows = {}, [], {}
    for n in (3, 4, 6, 12):
        for sleep_ms in (0, 50):
            distinct = []
            for rep in range(20):
                res, rows, _ = run_job(sc, rest, f"spread-{n}-{sleep_ms}-{rep}", list(range(n)),
                                       probe_task(sleep_ms))
                all_results += res
                all_rows.update(rows)
                distinct.append(len({r["cwd_exec"] for r in res}))
            want = min(n, args.executors)
            spread[f"n={n},sleep={sleep_ms}ms"] = {
                "distinct_min": min(distinct), "distinct_max": max(distinct),
                "jobs_with_n_distinct": sum(d == want for d in distinct), "jobs": len(distinct)}
    report["c_spread"] = spread
    report["c_pass"] = all(v["jobs_with_n_distinct"] == v["jobs"]
                           for k, v in spread.items() if not k.startswith("n=12"))
    report["b_binding"] = check_binding(all_results, all_rows)
    report["b_sample"] = [{k: all_rows[r["task_id"]][k] for k in ("taskId", "index", "executorId", "host")}
                          | {"self_host": r["host"], "self_ip": r["ip"], "self_cwd": r["cwd_exec"]}
                          for r in all_results[:3]]

    # ---------------------------------------------------------------- (e) granularity
    id_to_host = {}
    for r in all_results:
        id_to_host.setdefault(r["cwd_exec"], set()).add(r["host"])
    per_host = collections.Counter(h for hs in id_to_host.values() for h in hs)
    report["e_granularity"] = {
        "executor_to_host": {k: sorted(v) for k, v in sorted(id_to_host.items())},
        "executors_per_host": dict(sorted(per_host.items())),
        "pids_per_executor": {e: len({r["pid"] for r in all_results if r["cwd_exec"] == e})
                              for e in sorted(id_to_host)},
    }

    # ---------------------------------------------------------------- (d) kafka re-reads
    wl = WorkloadSection(total_events=6000, partitions=6, events_per_batch=600)
    events = generate_events(wl, seed=42)
    recreate_topic(BOOTSTRAP, TOPIC, wl.partitions)
    publish(BOOTSTRAP, TOPIC, events)
    log = EventLog(events, wl.partitions)
    expected, items = {}, []
    for b in range(wl.total_events // wl.events_per_batch):
        for s in batch_slices(wl, b):
            out = execute_task(TaskSpec(b, s, "driver"), log.read(s), "driver")
            expected[(b, s.partition)] = output_hash(b, s, out.partials)
            items.append((b, s.partition, s.offset_start, s.offset_end))
    res, rows, wall = run_job(sc, rest, "kafka-reread", items, kafka_reread_task(BOOTSTRAP, TOPIC))
    bad = [r for r in res if r["hash"] != expected[(r["batch_id"], r["partition"])] or not r["contiguous"]]
    read_ms = sorted(r["read_ms"] for r in res)
    report["d_kafka"] = {
        "slices": len(res), "hash_mismatch": len(bad), "records": sum(r["records"] for r in res),
        "executors_used": len({r["cwd_exec"] for r in res}),
        "read_ms_median": read_ms[len(read_ms) // 2], "read_ms_max": read_ms[-1],
        "job_wall_ms": round(wall, 1), "pass": len(res) == len(items) and not bad}
    report["b_binding_kafka_job"] = check_binding(res, rows)

    # ---------------------------------------------------------------- (a) kill
    execs = rest.active_executors()
    victim_ip = socket.gethostbyname(args.victim_host)
    victims = sorted((e for e, h in execs.items() if h in (args.victim_host, victim_ip)), key=int)
    victim = victims[0]
    siblings = [e for e in victims[1:]]
    kill = {"victim": victim, "victim_host": args.victim_host, "siblings_on_host": siblings,
            "before": execs}
    t0 = time.time()
    kill["returned"] = bool(sc._jsc.sc().killExecutor(victim))
    while victim in rest.active_executors() and time.time() - t0 < 30:
        time.sleep(0.2)
    kill["rest_removed_after_s"] = round(time.time() - t0, 2)
    kill["rest_removed"] = victim not in rest.active_executors()
    time.sleep(20)  # give the master time to (not) relaunch
    after = rest.active_executors()
    kill["after_20s"] = after
    kill["relaunched"] = len(after) >= len(execs)
    ms = master_state()
    kill["master_workers"] = [{"host": w["host"], "cores": w["cores"], "coresused": w["coresused"],
                               "state": w["state"]} for w in ms.get("workers", [])]
    hits_victim, hits_host = 0, 0
    for b in range(10):
        res, rows, _ = run_job(sc, rest, f"post-kill-{b}", list(range(12)), probe_task(20))
        hits_victim += sum(rows[r["task_id"]]["executorId"] == victim for r in res)
        hits_host += sum(r["host"] == args.victim_host for r in res)
    kill["tasks_on_victim_next_10_jobs"] = hits_victim
    kill["tasks_on_victim_host_next_10_jobs"] = hits_host
    t1 = time.time()
    kill["request_returned"] = bool(sc._jsc.sc().requestExecutors(1))
    restored = None
    while time.time() - t1 < 60:
        cur = rest.active_executors()
        if len(cur) >= len(execs):
            restored = cur
            break
        time.sleep(0.5)
    kill["restored_by_requestExecutors"] = restored is not None
    if restored is None:
        # Standalone without dynamic allocation starts with target 0, and killExecutors(adjust=True)
        # leaves it at max(0-1, 0); requestExecutors(+1) then asks for a total of 1 < live count.
        # Set the absolute target instead.
        t2 = time.time()
        empty = sc._jvm.org.apache.spark.api.python.PythonUtils.toScalaMap(sc._jvm.java.util.HashMap())
        kill["request_total_returned"] = bool(sc._jsc.sc().requestTotalExecutors(len(execs), 0, empty))
        while time.time() - t2 < 60:
            cur = rest.active_executors()
            if len(cur) >= len(execs):
                restored = cur
                break
            time.sleep(0.5)
        kill["restored_by_requestTotalExecutors_after_s"] = round(time.time() - t2, 2)
    kill["restored"] = restored is not None
    if restored:
        new = sorted(set(restored) - set(after))
        kill["new_executors"] = {e: restored[e] for e in new}
        kill["new_on_victim_host"] = any(h in (args.victim_host, victim_ip) for h in kill["new_executors"].values())
        used = collections.Counter()
        for b in range(3):
            res, rows, _ = run_job(sc, rest, f"post-restore-{b}", list(range(12)), probe_task(20))
            used.update(rows[r["task_id"]]["executorId"] for r in res)
        kill["tasks_per_executor_after_restore"] = dict(used)
    kill["pass_kill"] = (kill["returned"] and kill["rest_removed"] and not kill["relaunched"]
                         and hits_victim == 0)
    kill["pass"] = kill["pass_kill"] and kill["restored"]
    report["a_kill"] = kill

    out_dir = os.path.join(REPO, "output", "spikes")
    os.makedirs(out_dir, exist_ok=True)
    path = os.path.join(out_dir, f"stage2_spike_{args.topology}.json")
    with open(path, "w") as f:
        json.dump(report, f, indent=2, default=str)
    print(json.dumps(report, indent=2, default=str))
    sc.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
