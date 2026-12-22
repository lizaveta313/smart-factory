from dataclasses import replace
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from uuid import UUID, uuid4

from confluent_kafka import TIMESTAMP_LOG_APPEND_TIME
import pytest

from benchmarks import producer_capacity as capacity
from benchmarks.capacity_probe import Pacing, Timing, aligned_start, paced
from processor.models import epoch_ms
from producer.config import Config
from producer.generator import generate
from producer.kafka_output import MAIN_TOPIC
from producer.scheduler import SECOND


START = datetime(2026, 12, 15, tzinfo=UTC)
RUN_ID = UUID("a70ab340-30fe-4ad0-9cb6-d6ec742f55d1")


def config() -> Config:
    return Config.from_env({"DEVICE_COUNT": "60", "EVENTS_PER_SECOND": "1000", "RANDOM_SEED": "42",
                            "START_TIME_UTC": START.isoformat(), "RUN_ID": str(RUN_ID),
                            "LATE_EVENT_PROBABILITY": "0"}, START)


def test_pacing_probe_distinguishes_rebase_shift_from_small_wakeup_delays():
    period = SECOND // 1000
    trace = Pacing(config(), 0, SECOND)
    trace.origin = 0
    for ns in (0, period + 50_000, 3 * period + 400_000, 4 * period + 500_000):
        trace.last_now = ns
        trace.deadline()
        trace.event(ns)
    result = trace.report()
    assert result["rebases"] == 1
    assert result["whole_slots_skipped_at_rebases"] == 1
    assert result["rebase_shift_ns"] == period + 400_000
    assert result["rebase_fractional_ns"] == 400_000
    assert result["observed_generation_deadlines"] == 4
    assert result["timings"]["scheduler_lateness"]["max_ns"] == period + 400_000
    assert result["generation_bins_100ms"]["max_records"] == 4


def test_timing_keeps_maximum_and_declines_to_report_p99_for_small_samples():
    timing = Timing()
    timing.add(10, True)
    timing.add(20, True)
    timing.add(500, False)
    assert timing.result() == {"observed": 3, "samples": 2, "total_ns": 530, "max_ns": 500,
                               "p50_ns": 15, "p95_ns": 19.5, "p99_ns": None}


def test_sync_probe_records_elapsed_and_cpu_on_normal_finish(monkeypatch):
    from benchmarks import capacity_probe

    monotonic = iter([0, 3 * SECOND, 3 * SECOND, 3 * SECOND + 1])
    cpu = iter([0, SECOND])
    monkeypatch.setattr(capacity_probe, "monotonic_ns", lambda: next(monotonic))
    monkeypatch.setattr(capacity_probe, "process_time_ns", lambda: next(cpu))

    class FixedTime(datetime):
        @classmethod
        def now(cls, tz):
            return START

    def fake_run(_config, _plans, _clock, _sink, stop, report):
        assert stop()
        report("finished", {})
        return SimpleNamespace(emitted=0, queue_peak=0, backpressure_count=0)

    monkeypatch.setattr(capacity_probe, "datetime", FixedTime)
    monkeypatch.setattr(capacity_probe, "run", fake_run)
    result, valid = paced(config(), "A2", False, 1, 2)
    assert valid
    assert result["cpu_seconds"] == 1
    assert result["phases"]["measurement"]["wall_seconds"] == 2


def test_input_budget_uses_stock_retention_and_includes_second_scan():
    first = capacity.input_budget(10_000, 10, 60)
    repeat = capacity.input_budget(10_000, 10, 60, second_scan=True)
    assert first["planned_records"] == 700_000
    assert first["max_partition_bytes"] < first["retention_bytes_per_partition"] == 2**28
    assert first["required_retention_seconds"] + capacity.READ_TIMEOUT == repeat["required_retention_seconds"]


def test_capacity_phase_boundary_survives_wire_timestamp_precision():
    from producer.events import utc_timestamp

    now = START + timedelta(microseconds=998_450)
    start = aligned_start(now)
    boundary = start + timedelta(seconds=10)
    assert timedelta(seconds=2) < start - now <= timedelta(seconds=3)
    assert datetime.fromisoformat(utc_timestamp(boundary)) == boundary
    previous = boundary - timedelta(microseconds=1)
    assert datetime.fromisoformat(utc_timestamp(previous)) < boundary


@pytest.mark.parametrize("failure", [None, "expired", "duplicate", "gap", "skew"])
def test_streaming_reconciliation_checks_both_phase_orderings_and_broker_offsets(monkeypatch, failure):
    boundary = START + timedelta(seconds=10)
    end_time = boundary + timedelta(seconds=30)
    amounts = {"warmup": 64, "measurement": 80}
    ordered = list(zip(range(sum(amounts.values())), generate(config())))
    # Two distinct producer clients can interleave the phases on a Kafka partition.
    reordered = ordered[amounts["warmup"]:] + ordered[:amounts["warmup"]]
    partitions = dict.fromkeys(range(6), 0)
    fixture = []
    phases = {name: {"generated": n, "acknowledged_total": n, "acknowledged_payload_bytes": 0,
                     "failed_total": 0, "unknown_total": 0, "unsent_total": 0} for name, n in amounts.items()}
    for i, item in reordered:
        phase = "warmup" if i < amounts["warmup"] else "measurement"
        when = START if phase == "warmup" else boundary
        row = item.measurement
        if failure == "duplicate" and i == 65:
            row = replace(row, event_id=uuid4())
        skew = 2001 if failure == "skew" and i == 65 else int(i == 64)
        message = replace(row, event_time=when).publish(when - timedelta(milliseconds=skew))
        p = capacity.partition(message.device_id)
        offset = partitions[p]
        partitions[p] += 1
        phases[phase]["acknowledged_payload_bytes"] += len(message.payload)
        fixture.append(SimpleNamespace(value=lambda m=message: m.payload, key=lambda m=message: m.device_id.encode(),
                                       partition=lambda p=p: p, offset=lambda o=offset: o,
                                       topic=lambda: MAIN_TOPIC, error=lambda: None,
                                       timestamp=lambda stamp=when: (TIMESTAMP_LOG_APPEND_TIME, epoch_ms(stamp))))
    if failure == "gap":
        fixture.pop(0)
    final = {p: (int(failure == "expired" and p == 0), n) for p, n in partitions.items()}

    class Fixture:
        def assign(self, _assignment):
            self.messages = iter(fixture)

        def poll(self, _timeout):
            return next(self.messages)

        def pause(self, _assignment):
            pass

        def close(self):
            pass

    monkeypatch.setattr(capacity, "consumer", lambda _: Fixture())
    monkeypatch.setattr(capacity, "watermarks", lambda *_: final)
    initial = dict.fromkeys(range(6), (0, 0))
    result_input = {"phases": phases, "schedule": {"start": START.isoformat(),
                                                  "measurement": boundary.isoformat(), "end": end_time.isoformat()}}
    if failure:
        with pytest.raises(ValueError, match={"expired": "unavailable", "duplicate": "UUID", "gap": "coordinates",
                                             "skew": "clock-skew"}[failure]):
            capacity.reconcile_input("fixture", RUN_ID, initial, result_input)
    else:
        result = capacity.reconcile_input("fixture", RUN_ID, initial, result_input)
        assert result["passed"] and result["records"] == sum(amounts.values())
        assert result["phases"]["measurement"]["actual"] == amounts["measurement"]
        assert result["timestamp_skew_within_contract"]["max_publish_lead_ms"] == 1
