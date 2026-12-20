"""Stage 2 measurement (not a benchmark): fixed per-task cost of a no-op PySpark task.

    docker exec spark-driver python spikes/pyspark_task_overhead.py            # cluster
    docker exec spark-driver python spikes/pyspark_task_overhead.py local      # local[1]
"""
import sys, time, requests, statistics
sys.path.insert(0, "/opt/spark-app")
from pyspark.sql import SparkSession
local = len(sys.argv) > 1 and sys.argv[1] == "local"
b = SparkSession.builder.appName("task-overhead").config("spark.driver.host", "spark-driver") \
    .config("spark.driver.bindAddress", "0.0.0.0")
b = b.master("local[1]") if local else b.config("spark.executor.cores", "1")
spark = b.getOrCreate()
sc = spark.sparkContext
time.sleep(1 if local else 12)
def noop(i, it):
    for x in it: yield x
for n in (6, 60, 600):
    for rep in range(2):
        sc.setJobGroup(f"g{n}{rep}", "x")
        t = time.perf_counter(); sc.parallelize(range(n), n).mapPartitionsWithIndex(noop).collect(); wall = (time.perf_counter() - t) * 1000
    stage = sc.statusTracker().getJobInfo(sc.statusTracker().getJobIdsForGroup(f"g{n}1")[0]).stageIds[0]
    tasks = requests.get(f"http://localhost:4040/api/v1/applications/{sc.applicationId}/stages/{stage}/0/taskList?length=1000").json()
    run = [t["taskMetrics"]["executorRunTime"] for t in tasks]
    print(f"n={n:4d} job wall {wall:7.0f} ms  per-task run median {statistics.median(run)} ms  wall/(n/6) {wall/(n/6):.0f} ms")
spark.stop()
