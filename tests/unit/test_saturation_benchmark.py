from argparse import Namespace
from datetime import UTC, datetime, timedelta
from hashlib import sha256
import json
from uuid import uuid4

from confluent_kafka import TIMESTAMP_CREATE_TIME, TIMESTAMP_LOG_APPEND_TIME
import pytest

from benchmarks import admission
from benchmarks.backlog import (checked_stamp, checkpoint_covers, phase_for_offset, phase_intervals, run_backlog,
                                throughput_pair)
from benchmarks.backlog_dataset import distance_ms, historical_schedule, logical_record, tail_timestamp
from benchmarks.model import arguments
from benchmarks.reconciliation_kafka import verify_fences
from benchmarks.storage import retention
from benchmarks.topics import DLQ
from producer.config import Config
from producer.events import utc_timestamp
from producer.generator import generate
from producer.kafka_output import MAIN_TOPIC


def qualification():
    args = arguments(["--target-events-per-second", "10000", "--retention-bytes", "1073741824",
                      "--dlq-retention-bytes", "25769803776", "--probe-period", "16"])
    budget = retention(args, {p: n for p, n in enumerate((8, 11, 9, 13, 10, 9))}, 350)
    images = {name: "sha256:" + digest + "|linux/arm64" for name, (_, digest) in admission.IMAGES.items()}
    scans = budget["scenarios"]["conservative"]
    passed = {"result": "passed", "offset_verification": True, "data_mismatches": {}, "wall_seconds": 58.82,
              "input_count": budget["input_records"], "control_count": budget["control_records"],
              "dlq_count": scans["dlq_records_with_replay"], "dlq_unique_count": scans["unique_dlq_coordinates"],
              "dlq_replay_count": scans["unique_dlq_coordinates"] * 3, "accepted_count": budget["input_records"],
              "sql_result_rows": 25426}
    topic_config = {topic: {"partitions": count, "config": budget["topic_config_verified_during_initialization"][topic]}
                    for topic, count in ((MAIN_TOPIC, 6), (DLQ, 3))}
    def profile():
        return {"passes": [passed | {"first_after_preparation": True}, passed | {"first_after_preparation": False}],
                "runtime": {"images": [images[name].split("|")[0] for name in ("kafka", "postgres")]},
                "topic_config": topic_config, "fixture": {"sql": {"sliding_60s_10s": 2046, "window_conflicts": 0}}}
    proof = {"deadline_seconds": 120, "decision": "passed_diagnostic_reconciliation_gate",
             "first_and_repeat_qualified": {"D": True, "E": True}, "required_profile": {"exposure_seconds": 851},
             "verified_profiles": {"D": profile(), "E": profile()}}
    return proof, args, budget, images


@pytest.fixture
def qualified_source(tmp_path, monkeypatch):
    # The proof and runtime are synthetic, so use a separate qualified source tree.
    root = tmp_path / "qualified-source"
    manifest = {}
    for name in admission.RECONCILIATION_SOURCE:
        path = root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        content = f"Qualified test content for {name}\n".encode()
        path.write_bytes(content)
        manifest[name] = sha256(content).hexdigest()
    monkeypatch.setattr(admission, "ROOT", root)
    monkeypatch.setattr(admission, "RECONCILIATION_SOURCE", manifest)
    return root, manifest


def test_high_load_admission_with_accepted_proof(tmp_path, monkeypatch, qualified_source):
    proof, args, budget, images = qualification()
    artifact = tmp_path / "proof.json"
    raw = json.dumps(proof).encode()
    artifact.write_bytes(raw)
    args.high_load_evidence = str(artifact)
    monkeypatch.setattr(admission, "EVIDENCE_SHA256", sha256(raw).hexdigest())
    monkeypatch.setattr(admission, "runtime_images", lambda: images)
    assert admission.evidence_admission(args, budget) == {
        "decision": "admitted_diagnostic", "evidence_sha256": sha256(raw).hexdigest(),
        "reconciliation_source_sha256": qualified_source[1], "runtime_images": images,
    }
    artifact.write_bytes(raw + b"\n")
    assert admission.evidence_admission(args, budget)["decision"] == "blocked_before_live_load"
    args.high_load_evidence = None
    assert admission.evidence_admission(args, budget)["decision"] == "blocked_before_live_load"


def test_high_load_evidence_is_bound_to_its_runtime(tmp_path, monkeypatch, qualified_source):
    proof, args, budget, historical_runtime = qualification()
    historical = json.dumps(proof).encode()
    current = json.dumps({**proof, "stage": "9D.1"}).encode()
    artifact = tmp_path / "proof.json"
    args.high_load_evidence = str(artifact)
    monkeypatch.setattr(admission, "EVIDENCE_SHA256", sha256(historical).hexdigest())
    monkeypatch.setattr(admission, "EVIDENCE_9D1_SHA256", sha256(current).hexdigest())
    current_runtime = {name: f"sha256:{digest}|linux/arm64" for name, (_, digest) in admission.IMAGES_9D1.items()}
    monkeypatch.setattr(admission, "runtime_images", lambda: current_runtime)
    artifact.write_bytes(current)
    admitted = admission.evidence_admission(args, budget)
    assert admitted["decision"] == "admitted_diagnostic", admitted
    assert admitted["evidence_sha256"] == sha256(current).hexdigest()
    artifact.write_bytes(historical)
    assert "runtime image IDs" in admission.evidence_admission(args, budget)["reason"]
    monkeypatch.setattr(admission, "runtime_images", lambda: historical_runtime)
    admitted = admission.evidence_admission(args, budget)
    assert admitted["decision"] == "admitted_diagnostic", admitted
    (qualified_source[0] / "producer/kafka_read.py").write_bytes(b"Changed implementation\n")
    assert "reconciliation implementation differs" in admission.evidence_admission(args, budget)["reason"]


def test_high_load_deployment_preserves_preflight_selection(tmp_path, monkeypatch):
    proof, _, _, _ = qualification()
    current = json.dumps({**proof, "stage": "9D.1"}).encode()
    historical = json.dumps(proof).encode()
    selected = sha256(current).hexdigest()
    monkeypatch.setattr(admission, "EVIDENCE_9D1_SHA256", selected)
    monkeypatch.setattr(admission, "EVIDENCE_SHA256", sha256(historical).hexdigest())
    artifact = tmp_path / "proof.json"
    artifact.write_bytes(current)
    topics = proof["verified_profiles"]["D"]["topic_config"]
    admission.require_deployed_topics(topics, str(artifact), selected)
    artifact.write_bytes(historical)
    with pytest.raises(ValueError, match="evidence changed after preflight"):
        admission.require_deployed_topics(topics, str(artifact), selected)

    approved = admission.trusted_images(selected)
    cpu, memory = admission.BUDGET["taskmanager"]
    worker = {"service": "taskmanager", "image_id": "sha256:" + approved["jobmanager"][1],
              "cpu_limit": cpu, "memory_limit_bytes": memory * 2**20}
    admission.require_deployed_runtime([worker], admission.BUDGET, approved)
    with pytest.raises(ValueError, match="unexpected deployed image"):
        admission.require_deployed_runtime([worker], admission.BUDGET)
    with pytest.raises(ValueError, match="unexpected deployed resource limits"):
        admission.require_deployed_runtime([worker | {"cpu_limit": 0}], admission.BUDGET, approved)


@pytest.mark.parametrize(("fault", "reason"), [
    ("retention", "retention"), ("volume", "requested input"), ("replay", "replay"),
    ("sql", "PostgreSQL"), ("image", "runtime image"), ("limits", "resource limits"),
    ("exposure", "exposure"), ("deadline", "deadline"),
])
def test_high_load_incompatible_evidence(fault, reason):
    proof, args, budget, images = qualification()
    if fault == "retention":
        budget["topic_config_verified_during_initialization"][DLQ]["retention.bytes"] = "67108864"
    if fault == "volume":
        budget["input_records"] += 1
    if fault == "replay":
        proof["verified_profiles"]["D"]["passes"][0]["dlq_replay_count"] -= 1
    if fault == "sql":
        proof["verified_profiles"]["E"]["passes"][1]["sql_result_rows"] -= 1
    if fault == "image":
        images["kafka"] = "different"
    if fault == "limits":
        args.limits["kafka"] = (2, 1024)
    if fault == "exposure":
        budget["exposure_seconds"] += 1
    if fault == "deadline":
        args.reconciliation_timeout = 121
    with pytest.raises(ValueError, match=reason):
        admission.validate_evidence(proof, args, budget, images)


def test_backlog_timestamps_phase_and_tail():
    now = datetime(2026, 12, 15, 20, 0, tzinfo=UTC)
    schedule = historical_schedule(now, 20, 80)
    append_time = int(now.timestamp() * 1000)
    row = {"event_time": utc_timestamp(schedule.measurement), "published_at": utc_timestamp(now)}
    event, _ = checked_stamp(row, TIMESTAMP_LOG_APPEND_TIME, append_time)
    assert phase_for_offset(schedule, event, 100, 100) == "measurement"
    assert phase_for_offset(schedule, event - timedelta(milliseconds=1), 99, 100) == "warmup"
    with pytest.raises(ValueError, match="disagree"):
        phase_for_offset(schedule, event, 99, 100)
    with pytest.raises(ValueError, match="outside"):
        phase_for_offset(schedule, schedule.end, 200, 100)
    with pytest.raises(ValueError, match="LogAppendTime"):
        checked_stamp(row, TIMESTAMP_CREATE_TIME, append_time)
    with pytest.raises(ValueError, match="skew"):
        checked_stamp(row | {"event_time": utc_timestamp(now + timedelta(seconds=3))},
                      TIMESTAMP_LOG_APPEND_TIME, append_time)
    assert tail_timestamp(schedule) < now
    assert tail_timestamp(schedule) - timedelta(seconds=5, milliseconds=1) > schedule.end + timedelta(seconds=50)


def test_deterministic_logical_payload_independent_of_ids_and_origin():
    start = datetime(2026, 12, 15, tzinfo=UTC)
    def logical(now):
        options = {"RUN_ID": str(uuid4()), "DEVICE_COUNT": "60", "RANDOM_SEED": "42", "EVENTS_PER_SECOND": "1000"}
        config = Config.from_env(options, now)
        entries = generate(config)
        return [logical_record(event.device_id, "warmup", distance_ms(event.event_time, now),
                               event.device_type, dict(event.readings))
                for event in (next(entries).measurement for _ in range(500))]
    assert logical(start) == logical(start + timedelta(days=1))


def point(stamp, read, accepted, checkpoint=4, wm=100, pending=0):
    return {"monotonic_seconds": stamp, "attempt_identity": ("job",), "received_total": read,
            "accepted_total": accepted, "source_pending_records": pending,
            "checkpoints": {"completed": {"id": checkpoint}},
            "task_metrics": {"vertices": {"process-telemetry": {"subtasks": [{"currentInputWatermark": wm}]}}}}


def lag(stamp, offset):
    return {"monotonic_seconds": stamp, "partitions": {0: {"committed_offset": offset}}, "committed_lag_records": 0}


def test_backlog_checkpoint_coverage_and_expired_offsets():
    assert checkpoint_covers(point(2, 10, 9), lag(2, 10), {0: 10}, 3, 100)
    assert not checkpoint_covers(point(2, 10, 9), lag(2, 10), {0: 10}, 4, 100)
    assert not checkpoint_covers(point(2, 10, 9, pending=1), lag(2, 10), {0: 10}, 3, 100)
    assert not checkpoint_covers(point(2, 10, 9, wm=99), lag(2, 10), {0: 10}, 3, 100)
    assert not checkpoint_covers(point(2, 10, 9), lag(2, 9), {0: 10}, 3, 100)
    with pytest.raises(ValueError, match="range unavailable"):
        verify_fences({MAIN_TOPIC: {0: (1, 10)}}, {MAIN_TOPIC: {0: 10}})


def test_backlog_warmed_intervals_and_raw_accepted_rates():
    snapshots = [point(1, 10, 8), point(2, 20, 15), point(3, 25, 16), point(4, 35, 18), point(5, 40, 20)]
    lags = [lag(i, 10) for i in range(1, 6)]
    assert not phase_intervals(snapshots, lags, {0: 20}, {0: 40}, 100)
    assert not phase_intervals(snapshots, lags, {0: 10}, {0: 40}, 200)
    measured = phase_intervals(snapshots, lags, {0: 10}, {0: 40}, 100)
    assert [row["raw_events_per_second"] for row in measured] == [5, 10]
    assert [row["accepted_events_per_second"] for row in measured] == [1, 2]
    assert throughput_pair(snapshots[0], snapshots[1])["accepted"] == 7


def test_backlog_failed_preflight_is_incomplete_and_creates_no_stack(tmp_path, monkeypatch):
    import benchmarks.backlog as module
    monkeypatch.setattr(module, "ROOT_EVIDENCE", tmp_path)
    monkeypatch.setattr(module, "estimate", lambda _: {"errors": [], "topic_config_verified_during_initialization": {}})
    monkeypatch.setattr(module, "live_preflight", lambda *_: ({}, ["insufficient budget"]))
    monkeypatch.setattr(module, "environment", lambda *_: {})
    assert run_backlog({"parallelism": 2, "logical_eps": 500, "warmup_seconds": 10, "measurement_seconds": 10,
                        "label": "B0"}, {"max_main_processing_seconds": 480, "prep_budget_seconds": 180}) == "incomplete"
    result, = (tmp_path / "backlog").glob("*/summary.json")
    assert json.loads(result.read_text())["reason"] == "insufficient budget"


def test_forecast_suppresses_rung_beyond_fixed_processing_budget(tmp_path):
    from benchmarks.backlog import backlog_forecast

    path = tmp_path / "completed"
    path.mkdir()
    (path / "summary.json").write_text(json.dumps({
        "run_id": "small", "status": "completed", "input_count": 300_000,
        "planned": {"logical_eps": 1000, "parallelism": 4},
        "job_submission_seconds": 10, "preparation_seconds": 12,
    }))
    (path / "backlog-timeline.json").write_text(json.dumps({
        "main_received_first_observed_monotonic": 300, "submit_started_monotonic": 100,
    }))
    plan = {"max_main_processing_seconds": 480, "prep_budget_seconds": 180}
    spec = {"logical_eps": 1000, "parallelism": 4, "main_records": 1_000_000}
    forecast = backlog_forecast(tmp_path, spec, plan)
    assert forecast["decision"] == "not_run"
    assert forecast["forecast_main_seconds"] == pytest.approx(643.3333)
    assert forecast["forecast_preparation_seconds"] == pytest.approx(40)


def test_kafka_initialization_only_retries_transient_new_topic(monkeypatch, tmp_path):
    from types import SimpleNamespace
    from benchmarks.run import initialize_topics

    responses = iter([SimpleNamespace(returncode=1, stdout='{"kind":"topic_created"}', stderr="UNKNOWN_TOPIC_OR_PART"),
                      SimpleNamespace(returncode=0, stdout="configuration confirmed", stderr="")])
    stack = SimpleNamespace(directory=tmp_path, compose=lambda *args, **kwargs: next(responses), scrub=lambda text: text)
    initialize_topics(stack)
    assert "UNKNOWN_TOPIC_OR_PART" in (tmp_path / "kafka-init.log").read_text()
    assert (tmp_path / "kafka-init-retry.log").read_text() == "configuration confirmed"
    monkeypatch.setattr(stack, "compose", lambda *args, **kwargs: SimpleNamespace(
        returncode=1, stdout="", stderr="insufficient retention"))
    with pytest.raises(RuntimeError, match="Kafka initialization failed"):
        initialize_topics(stack)


def test_post_run_rest_export_preserves_missing_subtask_counter(tmp_path):
    import httpx

    from benchmarks.run import export_checkpoint_details

    def respond(request):
        if request.url.path == "/jobs/job":
            return httpx.Response(200, json={"vertices": [
                {"id": "process", "name": "process-telemetry", "parallelism": 2},
            ]})
        if "/subtasks/0/" in request.url.path:
            return httpx.Response(200, json=[{"id": "process-telemetry.too_late_total", "value": "159"}])
        return httpx.Response(200, json=[])

    with httpx.Client(base_url="http://flink", transport=httpx.MockTransport(respond)) as rest:
        export_checkpoint_details(tmp_path, rest, "job", {"history": []})
    data = json.loads((tmp_path / "final-outcome-subtasks.json").read_text())
    assert [row["counters"]["too_late_total"] for row in data["rows"]] == ["159", None]
