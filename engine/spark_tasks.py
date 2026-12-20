"""Code that crosses the driver/executor boundary in SparkEngine.

* ``routed_rdd``: one partition per work item, each with a *preferred host*
  (``SparkContext.makeRDD`` with location preferences, through py4j). This is
  the Spark-sanctioned way for an application to ask for placement
  (``RDD.preferredLocations``). Spark's JVM scheduler still makes the final
  decision, and the driver's status store records where each task really ran.
* ``make_task_fn``: what an executor runs. It reads its offset slice from Kafka,
  runs ``engine.task_fn.execute_task`` (the same function SimEngine runs) under
  the executor-scoped fault model of the host it runs on, and returns an
  encoded ``TaskOutput``.
* ``planned_offsets``: the Kafka offset ranges of a ``foreachBatch`` micro-batch,
  read on the driver from the batch's RDD lineage (no data is read).

Only ``encode`` / ``decode`` are importable without PySpark.
"""
from __future__ import annotations

import json
from typing import Dict, List, Sequence

from core.events import Slice
from core.partials import partials_from_rows, partials_to_rows
from engine.task_fn import TaskOutput, TaskSpec


# ---------------------------------------------------------------------- wire format
def encode(out: TaskOutput, host: str, task_id: int, index: int) -> Dict:
    s = out.spec.slice
    return {"index": index, "task_id": task_id, "host": host, "executor_id": out.executor_id,
            "batch_id": out.spec.batch_id, "p": s.partition, "s": s.offset_start, "e": s.offset_end,
            "role": out.spec.role, "replica": out.spec.replica, "rows": partials_to_rows(out.partials),
            "input_count": out.input_count, "processed_count": out.processed_count,
            "attack_active": out.attack_active, "attack_type": out.attack_type,
            "records_modified": out.records_modified, "records_dropped": out.records_dropped,
            "partials_forged": out.partials_forged, "injected_delay_ms": out.injected_delay_ms,
            "self_ms": out.duration_ms}


def decode(d: Dict, executor_id: str) -> TaskOutput:
    spec = TaskSpec(d["batch_id"], Slice(d["p"], d["s"], d["e"]), d["role"], d["replica"])
    return TaskOutput(
        spec=spec, executor_id=executor_id,
        partials=dict(sorted(partials_from_rows(d["rows"]).items())),
        input_count=d["input_count"], processed_count=d["processed_count"],
        attack_active=d["attack_active"], attack_type=d["attack_type"],
        records_modified=d["records_modified"], records_dropped=d["records_dropped"],
        partials_forged=d["partials_forged"], injected_delay_ms=d["injected_delay_ms"],
    )


def payload(batch_id: int, s: Slice, role: str, replica: int) -> str:
    return json.dumps({"b": batch_id, "p": s.partition, "s": s.offset_start, "e": s.offset_end,
                       "role": role, "r": replica}, separators=(",", ":"))


# ---------------------------------------------------------------------- executor side
def make_task_fn(bootstrap: str, topic: str, attack, exec_of_host: Dict[str, str], timeout_ms: int):
    def run(index, iterator):
        import socket
        import time as _time

        from pyspark import TaskContext

        from core.events import Slice as _Slice
        from engine.kafka_io import read_slice
        from engine.task_fn import TaskSpec as _Spec
        from engine.task_fn import execute_task

        host = socket.gethostname()
        # the fault model is scoped by the *host* this task really runs on
        executor_id = exec_of_host.get(host, host)
        task_id = TaskContext.get().taskAttemptId()
        for raw in iterator:
            d = json.loads(raw)
            s = _Slice(d["p"], d["s"], d["e"])
            t0 = _time.perf_counter()
            records = read_slice(bootstrap, topic, s, timeout_ms)
            out = execute_task(_Spec(d["b"], s, d["role"], d["r"]), records, executor_id, attack,
                               sleep=_time.sleep)
            out.duration_ms = (_time.perf_counter() - t0) * 1000.0
            yield json.dumps(encode(out, host, task_id, index), separators=(",", ":"))
    return run


# ---------------------------------------------------------------------- driver side
def routed_rdd(sc, payloads: Sequence[str], hosts: Sequence[str]):
    from pyspark import RDD
    from pyspark.serializers import UTF8Deserializer

    jvm = sc._jvm
    tag = getattr(getattr(jvm.scala.reflect, "ClassTag$"), "MODULE$").apply(
        jvm.java.lang.Class.forName("java.lang.String"))
    pairs = jvm.java.util.ArrayList()
    for item, host in zip(payloads, hosts):
        locs = jvm.java.util.ArrayList()
        locs.add(host)
        pairs.add(jvm.scala.Tuple2(item, jvm.PythonUtils.toSeq(locs)))
    srdd = sc._jsc.sc().makeRDD(jvm.PythonUtils.toSeq(pairs), tag)
    return RDD(srdd.toJavaRDD(), sc, UTF8Deserializer())


def planned_offsets(df) -> List[Slice]:
    """Offset ranges of a foreachBatch micro-batch, read from its plan's DataSourceRDD partitions."""
    ranges: List[Slice] = []
    stack = [df._jdf.queryExecution().executedPlan().execute()]
    while stack:
        rdd = stack.pop()
        if rdd.getClass().getName().endswith("DataSourceRDD"):
            parts = rdd.getPartitions()
            for j in range(len(parts)):
                ips = parts[j].inputPartitions()
                for k in range(ips.size()):
                    r = ips.apply(k).offsetRange()
                    ranges.append(Slice(int(r.topicPartition().partition()), int(r.fromOffset()),
                                        int(r.untilOffset())))
            continue
        deps = rdd.dependencies()
        for i in range(deps.size()):
            stack.append(deps.apply(i).rdd())
    return sorted(ranges)
