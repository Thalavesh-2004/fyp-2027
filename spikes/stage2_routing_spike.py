"""Stage 2.2 pre-check (not part of the engine): host-preferred routing and foreachBatch offsets.

    docker exec spark-driver python spikes/stage2_routing_spike.py

1. routing: an RDD built with per-element host preferences (SparkContext.makeRDD with
   location prefs, through py4j) runs each task on the preferred worker.
2. offsets: inside foreachBatch the driver reads the micro-batch's Kafka offset ranges
   from the planned scan (no data read), and maxOffsetsPerTrigger=600 over 6 equal
   partitions gives exactly 100 offsets per partition per batch.
"""
from __future__ import annotations

import collections
import json
import os
import socket
import sys
import tempfile
import time

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, REPO)

from pyspark import RDD  # noqa: E402
from pyspark.serializers import UTF8Deserializer  # noqa: E402
from pyspark.sql import SparkSession  # noqa: E402

from core.config import WorkloadSection  # noqa: E402
from producer.generator import generate_events  # noqa: E402
from producer.kafka_publisher import publish, recreate_topic  # noqa: E402

TOPIC = "routing-spike"


def routed_rdd(sc, payloads, hosts):
    jvm = sc._jvm
    tag = getattr(getattr(jvm.scala.reflect, "ClassTag$"), "MODULE$").apply(
        jvm.java.lang.Class.forName("java.lang.String"))
    pairs = jvm.java.util.ArrayList()
    for payload, host in zip(payloads, hosts):
        locs = jvm.java.util.ArrayList()
        locs.add(host)
        pairs.add(jvm.scala.Tuple2(payload, jvm.PythonUtils.toSeq(locs)))
    srdd = sc._jsc.sc().makeRDD(jvm.PythonUtils.toSeq(pairs), tag)
    return RDD(srdd.toJavaRDD(), sc, UTF8Deserializer())


def main():
    spark = (SparkSession.builder.appName("routing-spike")
             .config("spark.driver.host", "spark-driver").config("spark.driver.bindAddress", "0.0.0.0")
             .config("spark.locality.wait", "3s").config("spark.sql.shuffle.partitions", "6")
             .getOrCreate())
    sc = spark.sparkContext
    sc.setLogLevel("WARN")
    deadline = time.time() + 90
    while sc._jsc.sc().getExecutorMemoryStatus().size() < 7 and time.time() < deadline:
        time.sleep(1)
    report = {}

    # ---- 1. routing
    hosts_all = [f"spark-worker-{k}" for k in range(1, 7)]
    trials = collections.Counter()
    for rep in range(30):
        # mix: one task per host, then 2 tasks on one host (queueing), then all 6 on one host
        if rep < 10:
            want = hosts_all[rep % 6:] + hosts_all[:rep % 6]
        elif rep < 20:
            want = hosts_all + [hosts_all[rep % 6]] * 2
        else:
            want = [hosts_all[rep % 6]] * 6
        payloads = [json.dumps({"i": i}) for i in range(len(want))]
        got = routed_rdd(sc, payloads, want).mapPartitions(
            lambda it: [(json.loads(x)["i"], socket.gethostname()) for x in it]).collect()
        for i, h in got:
            trials["honored" if h == want[i] else "moved"] += 1
    report["routing"] = dict(trials)

    # ---- 2. offsets inside foreachBatch
    wl = WorkloadSection(total_events=6000, partitions=6, events_per_batch=600)
    recreate_topic("kafka:9092", TOPIC, 6)
    publish("kafka:9092", TOPIC, generate_events(wl, 42))
    seen = []

    def on_batch(df, epoch_id):
        ranges = []
        stack, chain = [df._jdf.queryExecution().executedPlan().execute()], []
        while stack:
            rdd = stack.pop()
            name = rdd.getClass().getName()
            chain.append(name)
            if name.endswith("DataSourceRDD"):
                parts = rdd.getPartitions()
                for j in range(len(parts)):
                    ips = parts[j].inputPartitions()
                    for k in range(ips.size()):
                        r = ips.apply(k).offsetRange()
                        ranges.append((r.topicPartition().partition(), r.fromOffset(), r.untilOffset()))
                continue
            deps = rdd.dependencies()
            for i in range(deps.size()):
                stack.append(deps.apply(i).rdd())
        if epoch_id == 0:
            report["rdd_chain"] = chain
        seen.append((epoch_id, sorted(ranges)))

    q = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", "kafka:9092")
         .option("subscribe", TOPIC).option("startingOffsets", "earliest")
         .option("maxOffsetsPerTrigger", 600).load()
         .writeStream.foreachBatch(on_batch)
         .option("checkpointLocation", tempfile.mkdtemp(prefix="ckpt-")).start())
    q.processAllAvailable()
    q.stop()
    expected = [(b, [(p, b * 100, b * 100 + 100) for p in range(6)]) for b in range(10)]
    report["offsets"] = {"batches": len(seen), "exact_match": seen == expected,
                         "first": seen[:2], "last": seen[-1:]}
    print(json.dumps(report, indent=1, default=str))
    spark.stop()


if __name__ == "__main__":
    main()
