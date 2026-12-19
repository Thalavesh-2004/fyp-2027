import pytest

from core.config import WorkloadSection
from core.events import Record, Slice
from producer.event_log import EventLog, batch_slices
from producer.generator import generate_events, sensor_ids


def test_generation_is_reproducible_and_seed_sensitive():
    w = WorkloadSection(total_events=3000)
    assert generate_events(w, 42) == generate_events(w, 42)
    assert generate_events(w, 42) != generate_events(w, 43)


def test_values_ranges_and_layout():
    w = WorkloadSection(total_events=6000, partitions=6)
    events = generate_events(w, 42)
    assert {e.sensor_id for e in events} == set(sensor_ids(5))
    for i, e in enumerate(events):
        assert e.event_id == i + 1
        assert e.partition == i % 6 and e.offset == i // 6
        assert 15.0 <= e.temperature <= 45.0 and 30.0 <= e.humidity <= 90.0
        assert round(e.temperature, 2) == e.temperature
    times = [e.event_time_ms for e in events]
    assert times == sorted(times)


def test_every_partition_carries_every_sensor():
    w = WorkloadSection(total_events=600 * 20)
    log = EventLog(generate_events(w, 42), w.partitions)
    for s in batch_slices(w, 0):
        assert {r.sensor_id for r in log.read(s)} == set(sensor_ids(5))


def test_batch_slices_tile_the_log():
    w = WorkloadSection(total_events=600 * 5)
    log = EventLog(generate_events(w, 42), w.partitions)
    seen = []
    for b in range(5):
        for s in batch_slices(w, b):
            assert s.size == 100
            seen.extend(r.event_id for r in log.read(s))
    assert sorted(seen) == list(range(1, 3001))


def test_read_out_of_bounds():
    w = WorkloadSection(total_events=600)
    log = EventLog(generate_events(w, 42), w.partitions)
    with pytest.raises(IndexError):
        log.read(Slice(0, 50, 101))


def test_non_contiguous_offsets_rejected():
    recs = [Record(0, 0, 1, 0, "S001", 20.0, 50.0), Record(0, 2, 2, 0, "S001", 20.0, 50.0)]
    with pytest.raises(ValueError):
        EventLog(recs, 1)


def test_kafka_message_round_trip():
    r = Record(2, 17, 103, 1_767_225_600_000, "S004", 31.07, 55.5)
    import json
    assert Record.from_message(2, 17, json.dumps(r.to_message()).encode()) == r
