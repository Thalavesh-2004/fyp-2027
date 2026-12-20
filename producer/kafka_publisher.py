"""Publish the deterministic workload to a real Kafka topic (cluster mode).

The topic is (re)created with exactly ``workload.partitions`` partitions and
each event is sent to an explicit partition (``event_index % P``), so Kafka
offsets equal ``event_index // P``, the same layout as ``EventLog``. Broker
auto-creation is never relied on (it would create a single partition).
"""
from __future__ import annotations

import json
import logging
import time
from typing import Sequence

from core.events import Record

log = logging.getLogger(__name__)


def recreate_topic(bootstrap: str, topic: str, partitions: int, timeout_s: float = 30.0) -> None:
    from kafka.admin import KafkaAdminClient, NewTopic
    from kafka.errors import UnknownTopicOrPartitionError

    admin = KafkaAdminClient(bootstrap_servers=bootstrap, client_id="fyp-topic-admin")
    try:
        if topic in admin.list_topics():
            try:
                admin.delete_topics([topic])
            except UnknownTopicOrPartitionError:
                pass
            deadline = time.time() + timeout_s
            while topic in admin.list_topics():
                if time.time() > deadline:
                    raise TimeoutError(f"topic {topic} was not deleted within {timeout_s}s")
                time.sleep(0.5)
        deadline = time.time() + timeout_s
        while True:
            try:
                admin.create_topics([NewTopic(name=topic, num_partitions=partitions, replication_factor=1)])
                break
            except Exception as exc:  # deletion may still be in flight on the broker
                if time.time() > deadline:
                    raise
                log.info("waiting to recreate topic %s: %s", topic, exc)
                time.sleep(1.0)
    finally:
        admin.close()


def publish(bootstrap: str, topic: str, events: Sequence[Record]) -> int:
    from kafka import KafkaProducer

    producer = KafkaProducer(
        bootstrap_servers=bootstrap,
        value_serializer=lambda v: json.dumps(v, separators=(",", ":")).encode("utf-8"),
        acks="all",
        linger_ms=20,
        max_in_flight_requests_per_connection=1,  # keep per-partition order == offset order
    )
    try:
        for rec in events:
            producer.send(topic, value=rec.to_message(), partition=rec.partition)
        producer.flush()
    finally:
        producer.close()
    return len(events)


def content_digest(events: Sequence[Record]) -> str:
    """Digest of exactly what ``publish`` would write (partition, offset, payload)."""
    import hashlib

    h = hashlib.sha256()
    for rec in events:
        h.update(f"{rec.partition}:{rec.offset}:".encode())
        h.update(json.dumps(rec.to_message(), sort_keys=True, separators=(",", ":")).encode())
    return h.hexdigest()


def topic_holds(bootstrap: str, topic: str, partitions: int, per_partition: int) -> bool:
    """True if ``topic`` exists with exactly ``partitions`` partitions, each holding offsets
    ``[0, per_partition)``. Topic names embed the content digest, so this identifies the data."""
    from kafka import KafkaConsumer, TopicPartition

    consumer = KafkaConsumer(bootstrap_servers=bootstrap, group_id=None, enable_auto_commit=False)
    try:
        parts = consumer.partitions_for_topic(topic)
        if not parts or len(parts) != partitions:
            return False
        tps = [TopicPartition(topic, p) for p in range(partitions)]
        begin, end = consumer.beginning_offsets(tps), consumer.end_offsets(tps)
        return all(begin[tp] == 0 and end[tp] == per_partition for tp in tps)
    finally:
        consumer.close()


def ensure_topic(bootstrap: str, prefix: str, events: Sequence[Record], partitions: int) -> str:
    """Publish ``events`` once to a topic named after their digest; reuse it when already complete."""
    topic = f"{prefix}-{content_digest(events)[:16]}"
    per_partition = len(events) // partitions
    if topic_holds(bootstrap, topic, partitions, per_partition):
        log.info("reusing topic %s", topic)
        return topic
    recreate_topic(bootstrap, topic, partitions)
    t0 = time.time()
    publish(bootstrap, topic, events)
    if not topic_holds(bootstrap, topic, partitions, per_partition):
        raise RuntimeError(f"topic {topic} does not hold the published events")
    log.info("published %d events to %s in %.1fs", len(events), topic, time.time() - t0)
    return topic
