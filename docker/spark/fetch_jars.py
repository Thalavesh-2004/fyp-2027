"""Download the spark-sql-kafka connector and its runtime deps into $SPARK_HOME/jars."""
import os
import sys
import time
import urllib.request

MVN = "https://repo1.maven.org/maven2"
JARS = [
    "org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.0/spark-sql-kafka-0-10_2.12-3.5.0.jar",
    "org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.0/spark-token-provider-kafka-0-10_2.12-3.5.0.jar",
    "org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar",
    "org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar",
]

dest = sys.argv[1]
for rel in JARS:
    target = os.path.join(dest, os.path.basename(rel))
    for attempt in range(5):
        try:
            with urllib.request.urlopen(f"{MVN}/{rel}", timeout=60) as r, open(target, "wb") as f:
                f.write(r.read())
            print("fetched", os.path.basename(rel), os.path.getsize(target), "bytes")
            break
        except OSError as exc:
            print("retry", rel, exc)
            time.sleep(3)
    else:
        sys.exit(f"could not fetch {rel}")
