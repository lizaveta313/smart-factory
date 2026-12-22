from dataclasses import replace
from datetime import UTC, datetime, timedelta
import asyncio
import json
from pathlib import Path
from types import SimpleNamespace
from uuid import UUID, uuid4, uuid5

import pytest

from backend.flink import Observation, throughput
from backend.models import FlinkMetrics
from benchmarks import probes as probe_module
from benchmarks.metrics import bytes_value, numeric, summarize_resources
from benchmarks.model import (
    Schedule, arguments, complete_sum, controls, describe, distribution, lag_row, partition,
)
from benchmarks.probes import Probes
from benchmarks.reconcile import compare_counts, reconcile
from benchmarks.run import (
    Live, accepted_intervals, advance, build_runtime_images, configuration, covered, growing, probe_start, retry,
)
from benchmarks.stack import Artifacts, Incomplete, atomic, select_subnets
from benchmarks.storage import disk_errors, retention
from benchmarks.topics import DLQ, specifications
from producer.catalog import build_catalog
from producer.config import Config
from producer.generator import generate
from producer.kafka_init import TOPICS
from producer.kafka_read import require_range


def test_configuration_stage9a_defaults_and_invalid():
    args = arguments([])
    assert (args.target_events_per_second, args.parallelism, args.taskmanagers, args.slots) == (100, 2, 1, 4)
    assert (args.warmup, args.measurement, args.late_event_probability) == (60, 180, 0)
    for flags in (["--parallelism", "5"], ["--measurement", "19"], ["--drain-timeout", "0"],
                  ["--late-event-probability", "nan"], ["--limit", "jobmanager=1,512"],
                  ["--devices", "0"], ["--resume"]):
        with pytest.raises(SystemExit) as error:
            arguments(flags)
        assert error.value.code == 2
    assert arguments(["--smoke"]).measurement == 10


def test_ordinary_build_isolates_image_tags(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    overlay = tmp_path / "compose.benchmark.json"
    original = {"services": {
        "kafka": {"ports": ["127.0.0.1:9094:9094"]},
        "kafka-init": {"image": "sf-benchmark-producer:3.11.18"},
        "simulator": {"image": "sf-benchmark-producer:3.11.18"},
        "jobmanager": {"image": "sf-benchmark-flink:1.20.6"},
        "taskmanager": {"image": "sf-benchmark-flink:1.20.6"},
        "database-init": {"image": "sf-benchmark-database:3.11.18"},
        "backend": {"image": "sf-benchmark-backend:3.11.18"},
        "dashboard": {"image": "sf-benchmark-dashboard:3.11.18"},
    }}
    atomic(overlay, original)
    builds = []

    def capture(*command: str, timeout: int) -> None:
        builds.append((command, timeout, json.loads(overlay.read_text())))

    stack = SimpleNamespace(overlay=overlay, project="sf-bench-test", args=SimpleNamespace(dashboard=True),
                            capture=capture)
    monkeypatch.delenv("BENCH_MATRIX_REUSE_IMAGES", raising=False)
    build_runtime_images(stack, pinned_runtime=True)
    monkeypatch.setenv("BENCH_MATRIX_REUSE_IMAGES", "1")
    build_runtime_images(stack, pinned_runtime=False)
    assert not builds and json.loads(overlay.read_text()) == original

    monkeypatch.delenv("BENCH_MATRIX_REUSE_IMAGES")
    build_runtime_images(stack, pinned_runtime=False)
    [(command, timeout, config)] = builds
    assert command == ("build.log", "build", "jobmanager", "kafka-init", "database-init", "backend", "dashboard")
    assert timeout == 360
    assert config["services"]["kafka"] == original["services"]["kafka"]
    assert {name: service["image"] for name, service in config["services"].items() if "image" in service} == {
        "kafka-init": "sf-bench-test-producer:3.11.18", "simulator": "sf-bench-test-producer:3.11.18",
        "jobmanager": "sf-bench-test-flink:1.20.6", "taskmanager": "sf-bench-test-flink:1.20.6",
        "database-init": "sf-bench-test-database:3.11.18", "backend": "sf-bench-test-backend:3.11.18",
        "dashboard": "sf-bench-test-dashboard:3.11.18",
    }


def test_retention_and_partitions():
    args = arguments([])
    assert distribution(20) == {0: 2, 1: 3, 2: 3, 3: 6, 4: 3, 5: 3}
    assert distribution(60) == {0: 8, 1: 11, 2: 9, 3: 13, 4: 10, 5: 9}
    latest, windows, tail, size = controls(60)
    population = {device.device_id for device in build_catalog(60)}
    assert len({device.device_id for group in (latest, windows, tail) for device in group.values()}) == 18
    assert size > 60
    assert all(partition(device.device_id) == p and device.device_id not in population
               for group in (latest, windows, tail) for p, device in group.items())
    assert retention(args, distribution(60), 330)["disk_budget_bytes"] > 2**31
    high = arguments(["--target-events-per-second", "10000"])
    initial = retention(high, distribution(60), 330)
    assert len(initial["errors"]) == 2
    assert all("retention is insufficient" in error for error in initial["errors"])
    high.retention_bytes = 2**30
    assert retention(high, distribution(60), 330)["estimated_max_bytes_by_topic_partition"]["sensor-events"] < 2**30
    assert len(retention(high, distribution(60), 330)["errors"]) == 1
    assert specifications(high.retention_bytes)["sensor-events"].config["retention.bytes"] == str(2**30)
    assert TOPICS["sensor-events"].config["retention.bytes"] == str(2**28)


def test_conservative_dlq_retention_includes_natural_outcomes_skew_and_replay():
    medium = arguments(["--target-events-per-second", "1000"])
    assert retention(medium, distribution(60), 350)["profile"] == "conservative"
    args = arguments(["--target-events-per-second", "10000", "--retention-bytes", str(2**30),
                      "--dlq-retention-bytes", str(8 * 2**30)])
    plan = retention(args, distribution(60), 350)
    assert args.late_event_probability == 0 and plan["profile"] == "conservative"
    worst = plan["scenarios"]["conservative"]
    expected = plan["scenarios"]["expected"]
    assert 0 < expected["unique_dlq_coordinates"] < worst["unique_dlq_coordinates"]
    assert worst["unique_dlq_coordinates"] == plan["main_records"] + plan["control_records"]
    assert worst["dlq_concentrated_bytes_per_partition"] > 8 * 2**30
    assert worst["dlq_even_bytes_per_partition"] <= 8 * 2**30
    assert plan["estimated_max_bytes_by_topic_partition"][DLQ] == worst["dlq_concentrated_bytes_per_partition"]
    single = retention(args, distribution(60), 350, restart_attempts=0)
    assert worst["dlq_log_bytes_with_replay"] == 4 * single["scenarios"]["conservative"]["dlq_log_bytes_with_replay"]
    assert single["errors"] == []
    assert len(plan["errors"]) == 1 and DLQ in plan["errors"][0]


def test_retention_rejects_bad_overrides_short_horizon_and_insufficient_disk():
    for flags in (["--dlq-retention-bytes", "0"], ["--dlq-retention-bytes", str(2**41)],
                  ["--reconciliation-timeout", "0"], ["--target-events-per-second", "10000",
                                                      "--retention-profile", "expected"]):
        with pytest.raises(SystemExit):
            arguments(flags)
    with pytest.raises(ValueError):
        specifications(None, -1)
    args = arguments([])
    specs = specifications(None, 128 * 2**20)
    plan = retention(args, distribution(60), 350, topic_specs=specs)
    short = replace(specs[DLQ], config=specs[DLQ].config | {"retention.ms": str(plan["exposure_seconds"] * 1000)})
    result = retention(args, distribution(60), 350, topic_specs=specs | {DLQ: short})
    assert len(result["errors"]) == 1 and "horizon" in result["errors"][0]
    assert specs[DLQ].partitions == TOPICS[DLQ].partitions == 3
    assert specs[DLQ].config["retention.ms"] == TOPICS[DLQ].config["retention.ms"] == "259200000"
    assert TOPICS[DLQ].config["retention.bytes"] == str(64 * 2**20)
    assert len(disk_errors(plan, plan["disk_budget_bytes"] - 1, plan["docker_disk_budget_bytes"] - 1)) == 2
    assert disk_errors(plan, plan["disk_budget_bytes"], plan["docker_disk_budget_bytes"]) == []


def test_resume_requires_same_dlq_retention_and_stores_effective_value(tmp_path):
    flags = ["--output", str(tmp_path), "--run-id", str(uuid4()), "--dlq-retention-bytes", str(128 * 2**20)]
    args = arguments(flags)
    config = configuration(args)
    directory = tmp_path / config["run_id"]
    evidence = Artifacts(directory, config, None)
    evidence.manifest["status"] = "completed"
    evidence.save()
    assert json.loads((directory / "manifest.json").read_text())["dlq_retention_bytes"] == 128 * 2**20
    assert retry(arguments(flags + ["--resume"]), config) == (str(args.run_id), True)
    changed = arguments(flags[:-1] + [str(256 * 2**20), "--resume"])
    with pytest.raises(ValueError, match="original run parameters"):
        retry(changed, configuration(changed))


@pytest.mark.parametrize("topic", ["sensor-events", DLQ])
def test_expired_offset_fence_is_unavailable(topic):
    require_range(topic, {0: (2, 9), 1: (1, 4)}, {0: 2, 1: 1}, {0: 9, 1: 4})
    with pytest.raises(ValueError, match=r"required \[1, 9\), available \[2, 9\)"):
        require_range(topic, {0: (2, 9)}, {0: 1}, {0: 9})
    with pytest.raises(ValueError, match="partitions"):
        require_range(topic, {0: (0, 9)}, {0: 0, 1: 0}, {0: 9, 1: 4})


def test_cohort_boundaries_are_aligned_and_half_open():
    now = datetime(2026, 12, 13, 10, 30, 3, 100000, UTC)
    schedule = Schedule.future(now, 60, 180)
    assert schedule.start.second == 10
    assert schedule.cohort(schedule.start) == "warmup"
    assert schedule.cohort(schedule.measurement - timedelta(milliseconds=1)) == "warmup"
    assert schedule.cohort(schedule.measurement) == "measurement"
    assert schedule.cohort(schedule.end - timedelta(milliseconds=1)) == "measurement"
    for value in (schedule.end, now):
        with pytest.raises(ValueError):
            schedule.cohort(value)


def test_throughput_counter_resets_attempt_changes_and_missing_metrics():
    metrics = FlinkMetrics()
    previous = Observation(metrics, "running", 10., ("id", 1, 2, ()), (10, 12))
    current = Observation(metrics, "running", 12., previous.identity, (15, 17))
    assert throughput(previous, current) == 5
    assert throughput(None, current) is None
    assert throughput(previous, Observation(metrics, "running", 12., current.identity, (20, 1))) is None
    assert throughput(previous, Observation(metrics, "running", 12., ("id", 2, 2, ()), (20, 20))) is None
    assert throughput(previous, Observation(metrics, "running", 12., ("other", 1, 2, ()), (20, 20))) is None
    assert throughput(previous, Observation(metrics, "running", 12., previous.identity, None)) is None
    assert numeric("NaN") is None
    assert numeric("1.2") == 1.2
    assert numeric("-9223372036854775808") == -(2**63)


def test_kafka_lag_without_committed_position_and_watermark_fence():
    assert lag_row(0, 100, 92)["committed_lag_records"] == 8
    assert lag_row(0, 100, None)["committed_lag_records"] is None
    assert lag_row(3, 100, 2)["committed_before_log_start"]
    assert complete_sum([8, None]) is None
    assert complete_sum([8, 0]) == 8
    assert not covered({"partitions": {0: lag_row(0, 100, None)}}, {0: 80})
    assert not covered({"partitions": {0: lag_row(0, 100, 79)}}, {0: 80})
    assert covered({"partitions": {0: lag_row(0, 100, 80)}}, {0: 80})
    assert not advance([345, None], 300)
    assert advance([345, 300], 300)
    assert not growing([10, 30, None, 70, 90], 20)
    assert growing([10, 30, 50, 70, 90], 50)


def test_resources_units_and_statistics():
    assert bytes_value("1.5MiB") == 1572864
    assert bytes_value("5kB") == 5000
    assert bytes_value("--") is None
    summary = summarize_resources([{"service": "kafka", "cpu_percent": cpu, "network_rx_bytes": net}
                                   for cpu, net in ((100, 1000), (200, 2000), (None, 3000))])
    assert summary["kafka"] == {"cpu_percent": {"median": 150, "peak": 200},
                                "network_rx_bytes": {"median": 2000, "peak": 3000}}
    assert describe([])["p50"] is None
    assert describe([1, 2, 3])["p95"] == pytest.approx(2.9)
    assert describe([1, 2, 3])["p99"] is None
    assert describe(list(range(100)))["p99"] == pytest.approx(98.01)


def test_probe_exact_event_id_and_timeout(monkeypatch, tmp_path):
    current = [100.]
    monkeypatch.setattr(probe_module, "monotonic", lambda: current[0])
    async def advance_clock(seconds):
        current[0] += seconds

    monkeypatch.setattr(probe_module.asyncio, "sleep", advance_clock)
    replies = iter(["wrong", "expected", "other", "other", "other"])

    async def request(_path, **_kwargs):
        return {"latest": {"event_id": next(replies, "other")}}

    fake = Probes.__new__(Probes)
    fake.path = tmp_path
    fake.producer = SimpleNamespace(poll=lambda _seconds: None)
    fake.get = request
    fake.timeout, fake.interval = .5, .2
    fake.probes = []
    row = {"device_id": "motor-001", "event_id": "expected", "publish_monotonic_seconds": current[0],
           "delivery_error": None}
    found = asyncio.run(fake.observe_latest(row))
    assert found["outcome"] == "visible"
    assert found["latency_ms"] == pytest.approx(200)
    timed_out = asyncio.run(fake.observe_latest(row | {"publish_monotonic_seconds": current[0]}))
    assert timed_out["outcome"] == "timeout"
    assert timed_out["latency_ms"] is None
    assert len((tmp_path / "latency-probes.jsonl").read_text().splitlines()) == 2



def test_probe_start_avoids_rest_boundary_but_keeps_short_smoke_observable():
    assert probe_start(100, 95.8, 5, 280) == pytest.approx(102.8)
    assert probe_start(100, 99.1, 5, 280) == pytest.approx(101.1)
    assert probe_start(100, 94.8, 30, 110) == 100
    assert probe_start(100, None, 5, 280) == 100

def test_main_rate_excludes_only_bounded_control_events():
    probes = Probes.__new__(Probes)
    probes.published = [{"event_id": "probe", "publish_monotonic_seconds": 4}]
    probes.probes = [{"event_id": "probe", "first_visible_monotonic_seconds": 5}]
    assert probes.main_rate({"accepted_interval_start_monotonic_seconds": 3, "monotonic_seconds": 7,
                             "accepted_events_per_second_all_devices": 1.25}, 2, 9) == 1
    assert probes.main_rate({"accepted_interval_start_monotonic_seconds": 3, "monotonic_seconds": 4.5,
                             "accepted_events_per_second_all_devices": 1.25}, 2, 9) is None
    assert probes.main_rate({"accepted_interval_start_monotonic_seconds": 1, "monotonic_seconds": 7,
                             "accepted_events_per_second_all_devices": 1.25}, 2, 9) is None



def test_accepted_intervals_require_a_prior_warmup_watermark_for_same_attempt():
    initial = datetime(2026, 12, 13, tzinfo=UTC)
    bound = int(initial.timestamp() * 1000) - 1
    schedule = {"measurement_monotonic_seconds": [10, 40], "measurement_start_utc": initial.isoformat()}
    probes = SimpleNamespace(main_rate=lambda row, start, end: 100.0)
    rows = []
    for stamp, measure, attempt in ((10, bound - 1, 0), (15, bound, 0), (20, bound, 0), (25, bound, 0),
                                    (30, bound, 1), (35, bound, 1), (40, bound, 1)):
        rows.append({"observed_at": initial.isoformat(), "monotonic_seconds": stamp,
                     "accepted_interval_start_monotonic_seconds": stamp - 5, "attempt_identity": ("job", attempt),
                     "accepted_events_per_second_all_devices": 102.0,
                     "task_metrics": {"vertices": {"process-telemetry": {
                         "subtasks": [{"currentInputWatermark": measure} for _ in range(2)]}}}})
    result = accepted_intervals(rows, probes, schedule)
    assert [row["main_accepted_events_per_second"] for row in result] == [None, None, 100.0, None, None, 100.0]
    assert all(row["all_devices_accepted_events_per_second"] == 102.0 for row in result)

def test_drain_timeout_saves_residual_lag(monkeypatch, tmp_path):
    import benchmarks.run as runner
    clock = [0.]
    monkeypatch.setattr(runner, "monotonic", lambda: clock[0])
    live = Live.__new__(Live)
    live.args = SimpleNamespace(drain_timeout=2)
    live.path = tmp_path
    live.metrics = [{"source_pending_records": 0}]
    live.lags = [{"partitions": {0: lag_row(0, 10, 8)}, "committed_lag_records": 2}]
    live.summary = {}
    sent = []
    live.probes = SimpleNamespace(send=lambda *args: sent.append(args))

    async def pause(seconds):
        clock[0] += seconds

    live.pause = pause
    schedule = Schedule(datetime(2026, 12, 13, tzinfo=UTC), 10, 10)
    with pytest.raises(Incomplete, match="drain timeout"):
        asyncio.run(live.drain(schedule, {0: 9}, {0: build_catalog(1)[0]}))
    assert sent[0][0:2] == ("tail", 0)
    persisted = json.loads((tmp_path / "drain.json").read_text())
    assert persisted["source_pending_records"] == 0
    assert persisted["residual_kafka_lag"]["committed_lag_records"] == 2
    assert persisted["completed"] is False


def test_serialization_and_resume_do_not_overwrite_complete_run(tmp_path):
    args = arguments(["--output", str(tmp_path), "--run-id", str(uuid4()), "--resume"])
    initial = configuration(args)
    directory = tmp_path / initial["run_id"]
    evidence = Artifacts(directory, initial, None)
    with pytest.raises(RuntimeError):
        with evidence.phase("measurement"):
            raise RuntimeError("interrupted")
    assert json.loads((directory / "manifest.json").read_text())["phases"]["measurement"]["status"] == "interrupted"
    parent, skip = retry(args, initial)
    assert parent == initial["run_id"] and not skip and str(args.run_id) != parent
    attempt = Artifacts(tmp_path / str(args.run_id), configuration(args), parent)
    attempt.manifest["status"] = "completed"
    attempt.save()
    assert retry(args, initial) == (str(args.run_id), True)
    assert json.loads((directory / "config.json").read_text()) == initial
    atomic(tmp_path / "test.json", {"missing": None})
    assert json.loads((tmp_path / "test.json").read_text()) == {"missing": None}
    assert not list(tmp_path.glob("*.tmp"))
    assert select_subnets(["10.245.0.0/26", "fd00::/64"]) == ["10.245.0.64/27", "10.245.0.96/27"]


def test_reconciliation_separates_controls_and_records_deficits(monkeypatch):
    import benchmarks.reconcile as module
    from tests.integration.stream_reference import oracle_windows

    schedule = Schedule(datetime(2026, 12, 13, tzinfo=UTC), 10, 10)
    run_id = UUID("93dd64bb-d6d5-4db4-b4b2-e1539dd45d97")
    config = Config.from_env({"DEVICE_COUNT": "60", "RUN_ID": str(run_id), "ANOMALY_PROBABILITY": "0",
                              "LATE_EVENT_PROBABILITY": "0", "RANDOM_SEED": "42",
                              "START_TIME_UTC": schedule.measurement.isoformat()}, schedule.measurement, False)
    first = next(generate(config)).measurement.publish(schedule.measurement)
    value = json.loads(first.payload)
    p = partition(first.device_id)
    row = SimpleNamespace(key=lambda: first.device_id.encode(), value=lambda: first.payload,
                          partition=lambda: p, offset=lambda: 0)
    device = controls(60)[0][p]
    control = value | {"event_id": str(uuid4()), "device_id": device.device_id}
    aux = SimpleNamespace(key=lambda: device.device_id.encode(), value=lambda: json.dumps(control).encode(),
                          partition=lambda: p, offset=lambda: 1)
    empty = dict.fromkeys(range(6), 0)
    ends = empty | {p: 2}

    monkeypatch.setattr(module, "consumer", lambda _bootstrap: SimpleNamespace(close=lambda: None))
    monkeypatch.setattr(module, "watermarks", lambda _consumer, topic, deadline:
                        {key: (0, end) for key, end in (ends if topic == "sensor-events" else {0: 0}).items()})
    monkeypatch.setattr(module, "records", lambda _consumer, topic, *args:
                        iter([row, aux] if topic == "sensor-events" else []))
    sql = {"windows": oracle_windows([value], 10) + oracle_windows([value], 60),
           "latest": [value | {"has_anomaly": False}], "anomalies": [], "conflicts": 0}
    monkeypatch.setattr(module, "read_analytics", lambda *args: sql)
    phases = {"warmup": dict.fromkeys(("acknowledged_total", "generated_total"), 0),
              "measurement": dict.fromkeys(("acknowledged_total", "generated_total"), 1)}
    control_ack = {"partition": p, "offset": 1, "kind": "latest",
                   "device_id": device.device_id, "event_id": control["event_id"]}
    base = dict.fromkeys(("received_total", "accepted_total", "duplicate_total", "invalid_total", "too_late_total"), 0)
    base["attempt_identity"] = ("id",)
    final = base | {"accepted_total": 2, "received_total": 2}
    stack = SimpleNamespace(args=SimpleNamespace(devices=60, run_id=run_id, late_event_probability=0),
                            bootstrap="127.0.0.1:1234")
    result = reconcile(stack, schedule, empty, ends, ends, {"phases": phases}, [control_ack], base, final)
    assert result["passed"] and result["control_records"]["latest"] == 1
    assert result["cohorts"]["measurement"]["accepted_vs_tumbling"] == compare_counts(1, 1)
    for counter in ("duplicate_total", "invalid_total", "too_late_total"):
        final[counter] = None
    nullable = reconcile(stack, schedule, empty, ends, ends, {"phases": phases}, [control_ack], base, final)
    assert nullable["passed"]
    assert nullable["flink_counters"]["too_late_total"]["observed_delta"] is None
    assert nullable["flink_counters"]["too_late_total"]["verification"] == "offset_dlq_and_outcome_balance"
    monkeypatch.setattr(module, "FULL_REFERENCE_MAX", 1)
    compact = reconcile(stack, schedule, empty, ends, ends, {"phases": phases}, [control_ack], base, final)
    assert compact["passed"]
    assert compact["event_id_verification"] == "sha256_multiset_sum_per_device"
    assert not compact["full_independent_reference"]
    sql["windows"] = []
    result = reconcile(stack, schedule, empty, ends, ends, {"phases": phases}, [control_ack], base, final)
    assert not result["passed"]
    assert result["cohorts"]["measurement"]["accepted_vs_tumbling"]["unexplained_deficit"] == 1
    sql["windows"] = oracle_windows([value], 10)
    sql["windows"][0]["event_count"] = 2
    sql["conflicts"] = 1
    excess = reconcile(stack, schedule, empty, ends, ends, {"phases": phases}, [control_ack], base, final)
    assert excess["cohorts"]["measurement"]["accepted_vs_tumbling"]["unexplained_surplus"] == 1
    assert excess["mismatches"]["window_result_conflicts"] == 1


def test_streaming_reconciliation_mass_rejection_and_replayed_source_coordinates(monkeypatch):
    import benchmarks.reconcile as module

    def message(value, p, offset, key=None):
        return SimpleNamespace(value=lambda: json.dumps(value).encode(), partition=lambda: p,
                               offset=lambda: offset, key=lambda: key)

    count = 600
    run_id = uuid4()
    schedule = Schedule(datetime(2026, 12, 15, tzinfo=UTC), 0, 10)
    device = build_catalog(1)[0].device_id
    p = partition(device)
    input_rows = [{"device_id": device, "event_id": str(uuid5(run_id, f"{device}:{i + 1}")),
                   "event_time": schedule.start.isoformat()} for i in range(count)]
    dlq = [message({"topic": "sensor-events", "partition": p, "offset": i, "reason": "too_late",
                    "event_id": r["event_id"], "device_id": device}, copy, i)
           for copy in range(3) for i, r in enumerate(input_rows)]
    monkeypatch.setattr(module, "FULL_REFERENCE_MAX", 0)
    monkeypatch.setattr(module, "consumer", lambda _: SimpleNamespace(close=lambda: None))
    monkeypatch.setattr(module, "watermarks", lambda _, topic, deadline:
                        {i: (0, count) for i in range(3)} if topic == DLQ else {p: (0, count)})
    monkeypatch.setattr(module, "records", lambda _, topic, *args:
                        iter(dlq) if topic == DLQ else
                        (message(row, p, i, device.encode()) for i, row in enumerate(input_rows)))
    monkeypatch.setattr(module, "read_analytics", lambda *args:
                        {"windows": [], "latest": [], "anomalies": [], "conflicts": 0})
    stack = SimpleNamespace(bootstrap="fixture", args=SimpleNamespace(devices=1, run_id=run_id))
    phases = {name: dict.fromkeys(("acknowledged_total", "generated_total"), total)
              for name, total in (("warmup", 0), ("measurement", count))}
    baseline = {"attempt_identity": ("job",)}
    final = baseline | {"received_total": count, "accepted_total": 0, "too_late_total": count}

    def compare():
        return reconcile(stack, schedule, {p: 0}, {p: count}, {p: count}, {"phases": phases}, [], baseline, final)

    result = compare()
    assert result["passed"]
    assert result["dlq"]["records"] == 3 * count
    assert result["dlq"]["unique_coordinates"] == count
    assert result["dlq"]["replayed_coordinate_records"] == 2 * count
    input_rows[-1]["event_id"] = input_rows[0]["event_id"]
    assert compare()["mismatches"]["uuid_fingerprint_by_device"] == 1
    different = json.loads(dlq[-1].value()) | {"reason": "invalid_json"}
    dlq[-1] = message(different, 2, count - 1)
    assert compare()["mismatches"]["inconsistent_dlq_reason"] == 1


def test_checkpoint_context_preserves_failure_message_and_nearby_samples(tmp_path):
    from benchmarks.run import checkpoint_context
    from benchmarks.stack import append

    checkpoint = {"id": 7, "status": "FAILED", "trigger_timestamp": 1797192000000,
                  "failure_timestamp": 1797192005000, "failure_message": "test fixture"}
    append(tmp_path / "checkpoints.jsonl", {"history": [checkpoint]})
    for seconds in (1797191990, 1797192003, 1797192012):
        append(tmp_path / "resources.jsonl", {"observed_at": datetime.fromtimestamp(seconds, UTC).isoformat(),
                                               "memory_bytes": seconds})
    checkpoint_context(tmp_path, 5)
    result = json.loads((tmp_path / "checkpoint-failure-context.json").read_text())
    observed, = result["failures"]
    assert observed["history"]["failure_message"] == "test fixture"
    samples, = observed["surrounding_samples"]["resources.jsonl"]
    assert samples["memory_bytes"] == 1797192003
