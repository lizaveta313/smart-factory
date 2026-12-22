from argparse import Namespace
from datetime import datetime, UTC, timedelta
import csv
import json
from types import SimpleNamespace
from uuid import uuid4, uuid5

import pytest

from benchmarks import reconcile as reconciliation
from benchmarks.model import Schedule, partition
from benchmarks.reconciliation_dataset import Reference, Scenario
from benchmarks.reconciliation_kafka import verify_fences
from producer.catalog import build_catalog
from producer.events import Measurement, utc_timestamp
from producer.kafka_read import records
from tests.integration.stream_reference import oracle_windows


def test_reference_windows_match_independent_batch_oracle_across_boundaries(tmp_path):
    device = build_catalog(1)[0]
    start = datetime(2026, 12, 15, tzinfo=UTC)
    dataset = []
    with (tmp_path / "anomalies.csv").open("w") as stream:
        model = Reference(stream, 1)
        for i, delta in enumerate((0, 9.999, 10, 59, 60)):
            when = start + timedelta(seconds=delta)
            readings = tuple((sensor.name, round(sensor.minimum + i / 1000, 3)) for sensor in device.sensors)
            event = Measurement(uuid5(uuid4(), str(i)), device.device_id, device.device_type, when, readings)
            dataset.append(json.loads(event.publish(when).payload))
            model.add(event)
        model.published[device.device_id] = utc_timestamp(when)
        model.write_results(tmp_path)
    with (tmp_path / "windows.csv").open() as stream:
        actual = {(device, kind, start, end): (int(count), json.loads(stats))
                  for device, kind, start, end, count, stats in csv.reader(stream)}
    expected = {(row["device_id"], row["window_kind"], row["window_start"], row["window_end"]):
                (row["event_count"], row["stats"]) for size in (10, 60) for row in oracle_windows(dataset, size)}
    assert actual == expected
    assert model.rows["latest"] == 1
    assert model.rows["anomalies"] == 0


def test_scenario_rejects_by_source_partition_position():
    partial = Scenario("A", 250_000, 5, 1, 1, 0)
    assert [offset for offset in range(13) if partial.rejects(offset)] == [4, 9]
    mass = Scenario("D", 2_400_000, 1, 4, 2, 792)
    assert mass.main_count * mass.dlq_passes == 9_603_168
    assert all(mass.rejects(i) for i in range(13))


def test_expired_offset_and_broker_end_mismatch():
    with pytest.raises(ValueError, match="range unavailable"):
        verify_fences({"input": {0: (1, 3)}}, {"input": {0: 3}})
    with pytest.raises(ValueError, match="differ from ACK"):
        verify_fences({"input": {0: (0, 4)}}, {"input": {0: 3}})


def test_production_reader_rejects_missing_record():
    record = SimpleNamespace(error=lambda: None, topic=lambda: "input", partition=lambda: 0, offset=lambda: 1)
    consumer = SimpleNamespace(assign=lambda _: None, poll=lambda _: record)
    with pytest.raises(ValueError, match="Unexpected record coordinates"):
        list(records(consumer, "input", {0: 0}, {0: 2}, float("inf")))


@pytest.mark.parametrize(("fault", "detection"), [
    ("same_reason_replay", None),
    ("missing_positive_rest_counter", "flink_too_late_total"),
    ("changed_attempt_identity", "flink_too_late_total"),
    ("wrong_coordinate", "dlq_outside_input_fence"),
    ("conflicting_reason", "inconsistent_dlq_reason"),
    ("wrong_uuid", "uuid_fingerprint_by_device"),
    ("missing_sql_latest", "latest_keys"),
    ("extra_sql_latest", "latest_keys"),
    ("invalid_event_count", "tumbling_keys_or_counts"),
    ("window_conflict", "window_result_conflicts"),
    ("deadline", None),
])
def test_production_reconciliation_faults(monkeypatch, fault, detection):
    schedule = Schedule(datetime(2026, 12, 15, tzinfo=UTC), 0, 10)
    run_id = uuid4()
    device, extra = build_catalog(2)
    p = partition(device.device_id)
    values = [
        json.loads(Measurement(uuid5(run_id, f"{device.device_id}:{i}"), device.device_id, device.device_type,
                               schedule.start, tuple((s.name, s.minimum) for s in device.sensors))
                   .publish(schedule.start).payload) for i in (1, 2)
    ]
    good = values[0]
    latest = [good | {"has_anomaly": False}]
    windows = oracle_windows([good], 10)
    dlq = {"offset": 1, "partition": p, "topic": "sensor-events", "reason": "too_late",
           "event_id": values[1]["event_id"], "device_id": device.device_id}
    envelopes = [dlq, dlq]
    conflicts = 0
    if fault == "wrong_coordinate":
        envelopes[1] = dlq | {"offset": 2}
    if fault == "conflicting_reason":
        envelopes[1] = dlq | {"reason": "invalid_timestamp"}
    if fault == "wrong_uuid":
        values[1]["event_id"] = str(uuid4())
    if fault == "missing_sql_latest":
        latest.clear()
    if fault == "extra_sql_latest":
        latest.append(good | {"device_id": extra.device_id, "has_anomaly": False})
    if fault == "invalid_event_count":
        windows[0]["event_count"] += 1
    if fault == "window_conflict":
        conflicts = 1

    def message(row, offset):
        return SimpleNamespace(value=lambda: json.dumps(row).encode(), offset=lambda: offset,
                               partition=lambda: p, key=lambda: device.device_id.encode())

    monkeypatch.setattr(reconciliation, "FULL_REFERENCE_MAX", 0)
    monkeypatch.setattr(reconciliation, "consumer", lambda _: SimpleNamespace(close=lambda: None))
    monkeypatch.setattr(reconciliation, "watermarks", lambda _, topic, until:
                        {p if topic == "sensor-events" else 0: (0, 2)})
    monkeypatch.setattr(reconciliation, "records", lambda _, topic, *bounds:
                        (message(row, i) for i, row in enumerate(values if topic == "sensor-events" else envelopes)))
    clock = [0.]

    def sql(*args):
        if fault == "deadline":
            clock[0] = 121.
        return {"windows": windows, "latest": latest, "anomalies": [], "conflicts": conflicts}

    monkeypatch.setattr(reconciliation, "monotonic", lambda: clock[0])
    monkeypatch.setattr(reconciliation, "read_analytics", sql)
    stack = SimpleNamespace(bootstrap="fixture", args=Namespace(devices=2, run_id=run_id))
    base = {"attempt_identity": ("job",)}
    final = base | {"received_total": 2, "accepted_total": 1, "too_late_total": 1}
    if fault == "missing_positive_rest_counter":
        final.pop("too_late_total")
    if fault == "changed_attempt_identity":
        final["attempt_identity"] = ("restarted-job",)
    phases = {"phases": {"warmup": {"generated_total": 0, "acknowledged_total": 0},
                         "measurement": {"generated_total": 2, "acknowledged_total": 2}}}

    def check():
        return reconciliation.reconcile(stack, schedule, {p: 0}, {p: 2}, {p: 2}, phases, [], base, final)

    if fault == "deadline":
        with pytest.raises(TimeoutError, match="reconciliation deadline exceeded"):
            check()
    else:
        actual = check()
        if detection:
            assert not actual["passed"] and actual["mismatches"][detection] == 1
            if fault in {"missing_positive_rest_counter", "changed_attempt_identity"}:
                assert actual["flink_counters"]["too_late_total"]["observed_delta"] is None
                assert actual["dlq"]["unique_coordinates"] == 1
        else:
            assert actual["passed"] and actual["dlq"]["unique_coordinates"] == 1
            assert actual["dlq"]["replayed_coordinate_records"] == 1
