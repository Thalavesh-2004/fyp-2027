"""SparkEngine on the real Docker cluster (Stage 2.3).

Runs only inside the ``spark-driver`` container with the cluster up::

    docker exec -e FYP_CLUSTER=1 spark-driver python -m pytest tests/cluster -m cluster

Everything is written to a per-test temp DB (see tests/conftest.py).
"""
from __future__ import annotations

import os
import sqlite3

import pytest

pytestmark = pytest.mark.cluster
if os.environ.get("FYP_CLUSTER") != "1":
    pytest.skip("cluster tests need FYP_CLUSTER=1 inside the spark-driver container", allow_module_level=True)
pytest.importorskip("pyspark")

from core.config import from_dict  # noqa: E402
from core.events import Slice  # noqa: E402
from engine.kafka_io import read_slice  # noqa: E402
from engine.sim_engine import SimEngine  # noqa: E402
from engine.spark_engine import SparkEngine  # noqa: E402
from engine.spark_rest import SparkRest  # noqa: E402
from experiments import parity  # noqa: E402
from producer.event_log import EventLog  # noqa: E402
from producer.generator import generate_events  # noqa: E402
from producer.kafka_publisher import ensure_topic  # noqa: E402
from scheduler.enforcement import SparkEnforcer  # noqa: E402

VC = {"enabled": True, "type": "VALUE_CORRUPTION", "byzantine_executors": ["exec-3"], "intensity": 0.2}


def _cfg(engine, batches=10, **over):
    d = {"experiment": {"id": "cl", "engine": engine, "seed": 42},
         "workload": {"total_events": 600 * batches, "partitions": 6, "events_per_batch": 600},
         "attack": VC}
    for k, v in over.items():
        d[k] = {**d.get(k, {}), **v}
    return from_dict(d)


def _db(cfg):
    conn = sqlite3.connect(cfg.storage.resolved_db_path())
    conn.row_factory = sqlite3.Row
    return conn


def test_executor_and_driver_kafka_reads_match_the_event_log():
    cfg = _cfg("spark")
    events = generate_events(cfg.workload, cfg.seed)
    topic = ensure_topic(cfg.spark.bootstrap, cfg.spark.topic_prefix, events, 6)
    log = EventLog(events, 6)
    for s in (Slice(0, 0, 100), Slice(5, 900, 1000), Slice(3, 450, 451)):
        assert read_slice(cfg.spark.bootstrap, topic, s) == log.read(s)


@pytest.mark.parametrize("mode", ["none", "full_replication", "trust_adaptive_ema", "driver_verify"])
def test_spark_matches_sim_decision_for_decision(mode):
    sim = _cfg("sim", defense={"mode": mode})
    spark = _cfg("spark", defense={"mode": mode})
    SimEngine(sim).run()
    s = SparkEngine(spark).run().summary
    assert s["timing_kind"] == "measured"
    rep = parity.compare(_db(spark), sim.run_id, spark.run_id)
    assert rep["identical"], {k: v for k, v in rep["integrity"].items() if not v["identical"]}
    conn = _db(spark)
    honored = conn.execute("SELECT COUNT(*), SUM(placement_honored), SUM(identity_match) FROM spark_tasks "
                           "WHERE run_id=? AND winner", (spark.run_id,)).fetchone()
    assert honored[0] > 0 and honored[0] == honored[1] == honored[2]
    offsets = conn.execute("SELECT COUNT(*), SUM(offsets_ok) FROM spark_batches WHERE run_id=?",
                           (spark.run_id,)).fetchone()
    assert offsets[0] == offsets[1] == spark.num_batches


def test_evict_kills_the_executor_and_no_task_reaches_it_afterwards():
    cfg = _cfg("spark", batches=12, defense={"mode": "trust_adaptive_ema", "evict_after": 3})
    SparkEngine(cfg).run()
    conn = _db(cfg)
    ev = conn.execute("SELECT * FROM enforcement_events WHERE run_id=?", (cfg.run_id,)).fetchall()
    assert len(ev) == 1 and ev[0]["executor_id"] == "exec-3" and ev[0]["action"] == "KILL_EXECUTOR"
    assert ev[0]["returned"] and ev[0]["effective"]
    after = conn.execute("SELECT COUNT(*) FROM spark_tasks WHERE run_id=? AND executor_id='exec-3' "
                         "AND batch_id >= ?", (cfg.run_id, ev[0]["batch_id"])).fetchone()[0]
    assert after == 0


def test_operator_readmission_restores_the_host():
    cfg = _cfg("spark")
    engine = SparkEngine(cfg)
    spark = engine._session()
    try:
        sc = spark.sparkContext
        rest = SparkRest(cfg.spark.ui_url, sc.applicationId, cfg.spark.rest_timeout_s)
        before = engine._await_executors(rest)
        enforcer = SparkEnforcer(sc, rest, engine.host_of, "readmit-test")
        killed = enforcer.evict(0, ["exec-3"])
        assert killed[0]["effective"]
        assert "spark-worker-3" not in rest.active_executors().values()
        back = enforcer.readmit(1, ["exec-3"], len(before))
        assert back[0]["returned"] and back[0]["effective"]
        new_ids = back[0]["spark_executor_ids"].split(",")
        assert not set(new_ids) & set(before)  # a fresh Spark executor id: trust must be keyed by host
    finally:
        spark.stop()
