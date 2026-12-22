"""Regression cases for evidence and safety in the fault recovery profile."""

import asyncio
from types import SimpleNamespace

import pytest

from benchmarks.recovery import (
    RecoveryLive, attempts, delivery_audit, durable_drain, guard_container, independent_checks,
    preserved_sql, restored_attempts, source_positions,
)
from benchmarks.simulator import ACK_RECORD
from benchmarks.stack import Incomplete, append

JOB_ID = "a" * 32
CONTAINER_ID = "b" * 64
PROJECT = "sf-bench-owned"


def container(**updates: object) -> dict:
    return {"id": CONTAINER_ID, "project": PROJECT, "service": "taskmanager", "status": "running",
            "oom": False, "restart_policy": "no", "restart_count": 0} | updates


@pytest.mark.parametrize("changes", [
    {"project": "some-other-project"}, {"service": "kafka"}, {"id": "b" * 12},
    {"status": "exited"}, {"oom": True}, {"restart_policy": "always"}, {"restart_count": 1},
])
def test_fault_requires_owned_immutable_taskmanager(changes: dict) -> None:
    guard_container(container(), PROJECT, "taskmanager", running=True)
    with pytest.raises(Incomplete):
        guard_container(container(**changes), PROJECT, "taskmanager", running=True)


def metric(attempt: int, state: str = "RUNNING") -> dict:
    started = 100 + attempt
    return {"attempt_identity": (JOB_ID, started, 1, (("v1", ((0, attempt, started, "worker"),)),)),
            "task_metrics": {"job_id": JOB_ID, "job_status": "RUNNING", "vertices": {
                key: {"vertex_id": key, "parallelism": 1, "attempts": [{"subtask": 0, "attempt": attempt,
                        "status": status, "start-time": started, "taskmanager-id": "worker"}]}
                for key, status in (("v1", "RUNNING"), ("v2", state))}},
            "checkpoints": {"completed": {"id": 8, "latest_ack_timestamp": 5000}, "restored": None}}


def test_attempt_identity_checks_every_expected_subtask() -> None:
    before = attempts(metric(0), JOB_ID)
    assert len(before) == 2
    assert attempts(metric(0), "different-job") is None
    assert attempts(metric(1, "DEPLOYING"), JOB_ID) is None
    assert restored_attempts(before, attempts(metric(1), JOB_ID))
    assert not restored_attempts(before, attempts(metric(0), JOB_ID))
    assert not restored_attempts(before, {("v1", 0): (1, 101, "worker")})


def test_injection_requires_a_newer_successful_checkpoint() -> None:
    live = SimpleNamespace(flink=SimpleNamespace(job_id=JOB_ID))
    row = metric(0)
    identity = row["attempt_identity"]
    assert RecoveryLive.eligible(live, row, 5, identity)
    assert not RecoveryLive.eligible(live, row, 6, identity)
    assert not RecoveryLive.eligible(live, metric(1), 5, identity)
    assert not RecoveryLive.eligible(live, row | {"checkpoints": None}, 5, identity)
    row["checkpoints"]["restored"] = {"id": 7}
    assert not RecoveryLive.eligible(live, row, 5, identity)


def test_drain_fences_every_partition_and_requires_zero_pending() -> None:
    identity = metric(1)["attempt_identity"]
    sample = {"attempt_identity": identity, "source_pending_records": 0}
    lag = {"committed_lag_records": 0, "partitions": {
        0: {"committed_offset": 11, "log_end_offset": 11}, 1: {"committed_offset": 9, "log_end_offset": 9}}}
    assert durable_drain(sample, lag, {0: 11, 1: 9}, identity)
    assert not durable_drain(sample, lag, {0: 11, 1: 10}, identity)
    assert not durable_drain(sample | {"source_pending_records": None}, lag, {0: 11, 1: 9}, identity)
    assert not durable_drain(sample, lag, {0: 11, 1: 9}, metric(0)["attempt_identity"])


def test_recovery_timeout_preserves_incomplete_status() -> None:
    live = SimpleNamespace(
        events={"fault_dispatched": {"monotonic_seconds": -1e20}},
        timing={"full_recovery_deadline_from_fault": 150},
    )
    with pytest.raises(Incomplete, match="recovery deadline exceeded"):
        asyncio.run(RecoveryLive.observe_recovery(live, {}, {}, []))


def test_source_positions_keep_only_unambiguous_nonnegative_offsets() -> None:
    row = {"task_metrics": {"source_last_emitted_offsets_by_subtask": [
        {"0": 100, "1": -1, "2": 1}, {"2": 3, "3": 91}, None]}}
    assert source_positions(row) == {0: 100, 3: 91}
    assert source_positions({"task_metrics": None}) == {}


def test_delivery_fence_checks_every_ack_and_keeps_unknown_phase_unknown(tmp_path) -> None:
    evidence = tmp_path / "producer-acks.bin"
    evidence.write_bytes(b"".join(ACK_RECORD.pack(sec * 10**9, sec * 10**9, 0, offset)
                                  for sec, offset in ((1, 0), (5, 2))))
    append(tmp_path / "control-deliveries.jsonl", {"partition": 0, "offset": 1, "delivery_error": None})
    result = {"offsets": {"drain_end": {0: 3}}}
    outcomes = {"acknowledged_total": 2, "failed_total": 0, "unknown_total": 0, "unsent_total": 0}
    phases = [("before", 0.), ("during", 5.)]
    producer = {"phases": {"measurement": outcomes}}
    audit = delivery_audit(tmp_path, result, producer, phases)
    assert audit["passed"] and audit["phases_by_callback_utc"]["during"]["acknowledged"] == 1
    outcomes["unknown_total"] = 1
    audit = delivery_audit(tmp_path, result, producer, phases)
    assert audit["passed"] is False
    assert audit["phases_by_callback_utc"]["during"]["unknown_total"] is None
    evidence.write_bytes(evidence.read_bytes() + ACK_RECORD.pack(7 * 10**9, 7 * 10**9, 0, 0))
    assert delivery_audit(tmp_path, result, producer, phases)["duplicate_coordinates"] == 1


def test_recovery_data_verdict_does_not_replace_standard_reconciliation() -> None:
    result = {"passed": False, "flink_counters": {"accepted_total": {"verification": None}},
              "mismatches": {"flink_accepted_total": 1, "window_result_conflicts": 1, "tumbling_keys_or_counts": 0}}
    preservation = {"passed": True}
    verdict = independent_checks(result, preservation, {"mismatched": 0}, {"passed": True})
    assert verdict["passed"] and verdict["window_result_conflicts"] == 1
    assert verdict["standard_reconciliation_passed"] is False
    assert verdict["counter_balance_available"] is False
    assert verdict["counter_mismatches"] == {"flink_accepted_total": 1}
    result["mismatches"]["tumbling_keys_or_counts"] = 1
    assert not independent_checks(result, preservation, {"mismatched": 0}, {"passed": True})["passed"]


def test_canonical_rows_and_same_event_first_persisted_at_must_survive() -> None:
    latest = {"event_time": "2026-12-16T00:00:00+00:00", "event_id": "id", "first_persisted_at": "original"}
    first = {"latest": {"d": latest}, "windows": {"w": "original"}, "anomalies": {"a": "original"}, "conflicts": []}
    assert preserved_sql(first, first)["passed"]
    afterward = {**first, "windows": {"w": "overwritten"},
                 "latest": {"d": latest | {"first_persisted_at": "changed"}}}
    report = preserved_sql(first, afterward)
    assert not report["passed"]
    assert report["windows"]["changed"] == ["w"]
    assert report["latest"]["changed_same_event"] == ["d"]


def test_missing_post_restore_counter_stays_null_even_when_api_is_fresh() -> None:
    live = SimpleNamespace(checkpoint_floor=9, events={"fresh_api": {"monotonic_seconds": 2.}})
    observed = {}
    live.mark = lambda name, stamp, **fields: observed.update({name: (stamp, fields)})
    checkpoint = {"id": 9, "restore_timestamp": 1000, "is_savepoint": False}
    row = {"checkpoints": {"counts": {"restored": 1}, "restored": checkpoint,
                           "completed": {"id": 9, "trigger_timestamp": 100}}, "accepted_total": None}
    RecoveryLive.recovery_progress(live, row, {"monotonic_seconds": 3.}, {})
    assert observed["new_processing"][1]["accepted_total"] is None
    assert "restored_checkpoint" in observed
    assert "post_restore_checkpoint" not in observed


def test_foreign_taskmanager_never_reaches_docker_kill(tmp_path, monkeypatch) -> None:
    from benchmarks import recovery

    called = []
    worker = "c" * 64
    simulator = "d" * 64
    states = {worker: container(id=worker, project="foreign"),
              simulator: container(id=simulator, service="simulator")}
    monkeypatch.setattr(recovery, "inspect_container", states.__getitem__)
    monkeypatch.setattr(recovery, "sql_snapshot", lambda _stack: {"latest": {}})
    monkeypatch.setattr(recovery, "docker", lambda *args, **_kwargs: called.append(args))
    live = SimpleNamespace(
        stack=SimpleNamespace(project=PROJECT), kafka=SimpleNamespace(sample=lambda: {}),
        flink=SimpleNamespace(job_id=JOB_ID), path=tmp_path)
    with pytest.raises(Incomplete, match="TaskManager ownership|taskmanager ownership"):
        asyncio.run(RecoveryLive.inject_fault(live, metric(0), worker, simulator, 0.))
    assert not called


def test_recovery_drain_refuses_a_second_restore() -> None:
    identity = metric(1)["attempt_identity"]
    live = SimpleNamespace(events={"fault_dispatched": {}}, recovered_identity=identity)
    sample = {"attempt_identity": identity, "source_pending_records": 0, "checkpoints": {"counts": {"restored": 1}}}
    lag = {"committed_lag_records": 0, "partitions": {0: {"committed_offset": 11, "log_end_offset": 11}}}
    assert RecoveryLive.drain_ready(live, sample, lag, {0: 11})
    sample["checkpoints"]["counts"]["restored"] = 2
    assert not RecoveryLive.drain_ready(live, sample, lag, {0: 11})
