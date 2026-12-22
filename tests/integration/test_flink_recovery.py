"""Stage 5C acceptance on isolated Compose stacks with real Kafka and PyFlink."""

from base64 import b64decode
from collections import Counter
from datetime import datetime
from operator import itemgetter
import json
import os
from pathlib import Path
import time

import pytest

from processor.models import epoch_ms
from scripts.kafka_check import coordinates
from tests.integration.flink_support import BASE, REJECTED, TOPIC, ends, event, inject, poll, read
from tests.integration.recovery_support import (
    ALIGNED, MANUAL_INTERVAL, Record, Recovery, batch, recovery_stack, tail,
)
from tests.integration.stream_reference import oracle_anomalies, oracle_windows

pytestmark = [pytest.mark.docker, pytest.mark.skipif(
    os.environ.get("RUN_FLINK_RECOVERY_DOCKER_TESTS") != "1",
    reason="set RUN_FLINK_RECOVERY_DOCKER_TESTS=1 to run the Stage 5C Docker tests",
)]
ORIGIN = epoch_ms(BASE) + ALIGNED


def verify_outputs(
    recovery: Recovery, all_events: list[Record], new_events: list[Record],
    boundary: Counter[tuple[str, str]] | None = None,
) -> dict[str, int]:
    events = [json.loads(payload) for _, _, payload in all_events]
    new = [json.loads(payload) for _, _, payload in new_events]
    devices = {event["device_id"] for event in events}
    # The oracle enumerates windows directly over source events, independently of base buckets and timers.
    expected = {
        "tumbling": oracle_windows(events, 10),
        "sliding": oracle_windows(events, 60),
        "anomaly": oracle_anomalies(new),
        "latest": [{
            "device_id": row["device_id"], "event_id": row["event_id"], "event_time": row["event_time"],
            "published_at": row["published_at"], "readings": row["readings"],
            "has_anomaly": bool(oracle_anomalies([row])),
        } for row in new],
    }
    keys = {
        "tumbling": ("device_id", "window_kind", "window_start"),
        "sliding": ("device_id", "window_kind", "window_start"),
        "anomaly": ("device_id", "event_id", "sensor"),
        "latest": ("device_id", "event_id"),
    }
    for channel, wanted in expected.items():
        def rows() -> list[dict]:
            return [{k: v for k, v in row.items() if k != "detected_at"}
                    for row in recovery.trace(channel, boundary) if row["device_id"] in devices]

        actual = poll(rows, lambda rows: len(rows) >= len(wanted), f"{channel} after restore", timeout=45)
        by_key = itemgetter(*keys[channel])
        assert sorted(actual, key=by_key) == sorted(wanted, key=by_key)
    expected_buckets = {(row["device_id"], int(datetime.fromisoformat(row["window_start"]).timestamp()) * 1000)
                        for row in expected["tumbling"]}
    removed = poll(lambda: [(row["device_id"], row["removed_start_ms"])
                            for row in recovery.trace("timer", boundary) if row["removed"] and row["device_id"] in devices],
                   lambda rows: len(rows) >= len(expected_buckets), "removal after last sliding window")
    assert Counter(removed) == Counter(expected_buckets)
    return {channel: len(rows) for channel, rows in expected.items()}


def assert_phases(recovery: Recovery, phases: dict[str, list[dict]]) -> None:
    start = {partition: 0 for partition in range(6)}
    final = ends(recovery.stack, TOPIC)
    records = read(recovery.stack, TOPIC, start, final)
    assert Counter(coordinates(row) for row in records) == Counter(
        coordinates(row) for acks in phases.values() for row in acks
    )
    recovery.evidence["source"] = {"start": start, "end": final, "phases": phases}


def graph_ids(recovery: Recovery, job_id: str, parallelism: int) -> dict[str, str]:
    vertices = recovery.api.job(job_id)["vertices"]
    assert all(v["parallelism"] == parallelism and v["maxParallelism"] == 128 for v in vertices)
    return {v["id"]: v["name"] for v in vertices}


def test_periodic_checkpoints_and_retention(tmp_path: Path) -> None:
    with recovery_stack(tmp_path) as recovery:
        stack = recovery.stack
        job_id = recovery.start(trace=False)
        settings = recovery.api.request(f"jobs/{job_id}/checkpoints/config")
        assert settings["mode"] == "exactly_once"
        assert settings["state_backend"] == "HashMapStateBackend"
        assert settings["checkpoint_storage"] == "FileSystemCheckpointStorage"
        assert [settings[k] for k in ("interval", "timeout", "min_pause", "max_concurrent")] == [5000, 60000, 1000, 1]
        assert settings["externalization"] == {"enabled": True, "delete_on_cancellation": False}
        assert not settings["unaligned_checkpoints"] and settings["tolerable_failed_checkpoints"] == 0
        simulated = stack.run(
            "run", "--rm", "--no-deps", "-T", "-e", "EVENTS_PER_SECOND=20", "-e", "RANDOM_SEED=42",
            "-e", "LATE_EVENT_PROBABILITY=0", "kafka-producer", "--sink", "kafka", "--count", "240", timeout=60,
        )
        stats, = [json.loads(line) for line in simulated.stderr.splitlines() if '"kind":"finished"' in line]
        assert stats["acknowledged_total"] == 240
        rejects = ends(stack, REJECTED)
        bad, = inject(stack, [(0, None, b"\xff")])
        final = poll(lambda: ends(stack, REJECTED), lambda positions: sum(positions.values()) == 1, "Kafka reject")
        row, = read(stack, REJECTED, rejects, final)
        assert coordinates(json.loads(b64decode(row["value_base64"]))) == coordinates(bad)
        history = poll(lambda: recovery.api.checkpoints(job_id), lambda row: row["counts"]["completed"] >= 10,
                       "ten completed checkpoints", timeout=85)
        recent = [row for row in history["history"] if row["status"] != "IN_PROGRESS"][:10]
        assert len(recent) == 10 and all(row["status"] == "COMPLETED" for row in recent)
        assert history["counts"]["restored"] == 0
        latest = history["latest"]["completed"]
        assert latest["state_size"] > 0 and latest["checkpointed_size"] > 0
        # The most recent two completed directories have metadata; subsumed ones disappear.
        root = f"/var/lib/flink/checkpoints/{job_id}"
        output = lambda: stack.run("exec", "-T", "jobmanager", "find", root, "-name", "_metadata").stdout.splitlines()
        retained = poll(output, lambda files: any(f"/chk-{latest['id']}/" in f for f in files) and len(files) == 2,
                        "two retained checkpoint metadata files")
        recovery.evidence.update(producer=stats, rejected=bad, retained=retained,
                                 checkpoint_files=recovery.verify_files(latest["external_path"]))
        recovery.collect("stable_series", job_id)
        assert recovery.api.job(job_id)["state"] == "RUNNING"


def test_taskmanager_failure_replays_only_uncheckpointed_offsets(tmp_path: Path) -> None:
    # Flink randomizes the first periodic trigger between min pause and the interval.
    with recovery_stack(tmp_path, FLINK_CHECKPOINT_INTERVAL_MS=MANUAL_INTERVAL,
                        FLINK_CHECKPOINT_MIN_PAUSE_MS=MANUAL_INTERVAL) as recovery:
        stack = recovery.stack
        job_id = recovery.start()
        a, b, c, d = (batch(delta) for delta in (1000, 2000, 3000, 4000))
        phases = {"A": inject(stack, a)}
        recovery.outcomes(phases["A"])
        cut_watermark = recovery.watermark(job_id, ORIGIN - 4001)
        checkpoint = recovery.checkpoint(job_id)
        cut = ends(stack, TOPIC)
        recovery.group_offsets(cut)
        phases["B"] = inject(stack, b)
        recovery.outcomes(phases["B"])
        rejected_start = ends(stack, REJECTED)
        phases["invalid"] = inject(stack, [(0, None, b"\xff")])
        poll(lambda: ends(stack, REJECTED), lambda positions: sum(positions.values()) == 1, "first rejection")
        recovery.collect("before_loss", job_id)
        before_trace, _ = recovery.traces()
        attempts = recovery.attempts(job_id)
        before_watermark = recovery.watermarks(job_id)
        assert recovery.api.checkpoints(job_id)["latest"]["completed"]["id"] == checkpoint["id"]

        fault = time.monotonic()
        stack.run("kill", "-s", "SIGKILL", "taskmanager")
        poll(lambda: recovery.api.request("overview"), lambda row: row["taskmanagers"] == 0,
             "loss of the only TaskManager", timeout=75)
        phases["C"] = inject(stack, c)
        stack.run("start", "taskmanager")
        recovery.api.wait_state(job_id, "RUNNING")
        running = time.monotonic()
        after_attempts = recovery.attempts(job_id)
        assert min(row["attempt"] for row in after_attempts) > max(row["attempt"] for row in attempts)
        recovered_watermark = recovery.watermarks(job_id)
        statistics = recovery.api.checkpoints(job_id)
        assert statistics["latest"]["restored"]["id"] == checkpoint["id"]
        assert statistics["counts"]["restored"] >= 1
        assert recovery.api.request("overview")["slots-total"] == 2
        replay = recovery.outcomes(phases["B"] + phases["C"], before_trace)
        resumed = time.monotonic()
        assert {row["outcome"] for row in replay} == {"accepted"}
        recovery.watermark(job_id, ORIGIN - 2001)

        phases["D"] = inject(stack, d + [a[0]])
        result = recovery.outcomes(phases["D"], before_trace)
        assert [row["outcome"] for row in result] == ["accepted"] * len(d) + ["duplicate"]
        assert result[-1]["event_id"] == json.loads(a[0][2])["event_id"]
        observed = {coordinates(row) for row in recovery.trace("outcome", before_trace)}
        assert observed == {coordinates(row) for phase in ("B", "C", "D") for row in phases[phase]}
        rejects = poll(lambda: ends(stack, REJECTED), lambda positions: sum(positions.values()) >= 2, "replayed rejection")
        rejected_rows = read(stack, REJECTED, rejected_start, rejects)
        assert [coordinates(json.loads(b64decode(row["value_base64"]))) for row in rejected_rows] == [
            coordinates(phases["invalid"][0]),
        ] * 2
        assert_phases(recovery, phases)
        recovery.outcomes(inject(stack, tail()), before_trace)
        compared = verify_outputs(recovery, a + b + c + d, b + c + d, before_trace)
        recovery.evidence.update(checkpoint_cut=cut, checkpoint=checkpoint, verified_outputs=compared,
                                 fault_to_running_s=round(running - fault, 3),
                                 fault_to_processing_s=round(resumed - fault, 3),
                                 watermark_at_checkpoint=cut_watermark, watermark_before=before_watermark,
                                 watermark_recovered=recovered_watermark,
                                 replay=replay, duplicate=result[-1], rejected_replay=rejected_rows)


def test_externalized_checkpoint_after_container_recreation(tmp_path: Path) -> None:
    with recovery_stack(tmp_path, FLINK_CHECKPOINT_INTERVAL_MS=MANUAL_INTERVAL,
                        FLINK_CHECKPOINT_MIN_PAUSE_MS=MANUAL_INTERVAL) as recovery:
        stack = recovery.stack
        old_job = recovery.start()
        old = [(0, *event(26, ALIGNED - 80_000))]
        old_acks = inject(stack, old)
        recovery.outcomes(old_acks)
        a, b = batch(1000), batch(2000)
        acks_a = inject(stack, a)
        recovery.outcomes(acks_a)
        recovery.watermark(old_job, ORIGIN - 4001)
        old_device = json.loads(old[0][2])["device_id"]
        poll(lambda: recovery.trace("timer"),
             lambda rows: any(row["device_id"] == old_device and row["removed"] for row in rows), "old bucket cleanup")
        checkpoint = recovery.checkpoint(old_job)
        path = checkpoint["external_path"]
        old_graph = graph_ids(recovery, old_job, 2)
        recovery.collect("before_cancel", old_job)
        assert recovery.cli("cancel", old_job)["state"] == "CANCELED"
        original_files = recovery.verify_files(path)
        recovery.save_logs("before-flink-recreation")
        # Replacing both Flink processes leaves the checkpoint and Kafka volumes attached.
        stack.run("up", "-d", "--no-deps", "--force-recreate", "--wait", "--wait-timeout", "130",
                  "jobmanager", "taskmanager", timeout=145)
        recovery.connect()
        assert recovery.verify_files(path) == original_files
        failed = recovery.cli("restore", "/var/lib/flink/checkpoints/missing", "--trace-results", check=False)
        assert failed["code"] != 0 and "snapshot metadata" in failed["stderr"] and recovery.api.active() == []
        new_job = recovery.start(snapshot=path)
        assert new_job != old_job and graph_ids(recovery, new_job, 2) == old_graph
        assert recovery.api.checkpoints(new_job)["latest"]["restored"]["id"] == checkpoint["id"]
        restored_watermark = recovery.watermarks(new_job)
        before_boundary = [(0, *event(26, ALIGNED - 79_000)), (0, *event(27, ALIGNED - 4002))]
        old_after_restore = inject(stack, before_boundary)
        late = recovery.outcomes(old_after_restore)
        assert [row["outcome"] for row in late] == ["accepted", "accepted"]
        assert late[0]["watermark_ms"] < late[0]["timestamp_ms"] < ORIGIN - 4001
        # With one active input, idleness lets its watermark reach the keyed operator.
        after_idle = recovery.watermark(new_job, ORIGIN - 9003)
        just_behind = [(0, *event(27, ALIGNED - 9003))]
        cutoff_acks = inject(stack, just_behind)
        assert recovery.outcomes(cutoff_acks)[0]["outcome"] == "too_late"
        acks = inject(stack, b + [a[0]])
        assert [row["outcome"] for row in recovery.outcomes(acks)] == ["accepted"] * len(b) + ["duplicate"]
        tail_acks = inject(stack, tail())
        recovery.outcomes(tail_acks)
        compared = verify_outputs(recovery, a + b + before_boundary, b + before_boundary)
        assert Counter(coordinates(row) for row in recovery.trace("outcome")) == Counter(
            coordinates(row) for row in old_after_restore + cutoff_acks + acks + tail_acks
        )
        assert_phases(recovery, {"snapshot": old_acks + acks_a, "old_event_time": old_after_restore,
                                 "cutoff": cutoff_acks, "new": acks, "tail": tail_acks})
        recovery.evidence.update(checkpoint=checkpoint, checkpoint_files=original_files, verified_outputs=compared,
                                 watermark_after_restore=restored_watermark, watermark_after_idle=after_idle,
                                 old_events=late, invalid_restore=failed)


def test_savepoint_stop_same_parallelism_and_ttl_expiry(tmp_path: Path) -> None:
    ttl = 35_000
    with recovery_stack(tmp_path, FLINK_CHECKPOINT_INTERVAL_MS=MANUAL_INTERVAL,
                        FLINK_DEDUP_TTL_MS=str(ttl)) as recovery:
        old_job = recovery.start()
        a, b = batch(1000), batch(2000)
        acks = inject(recovery.stack, a)
        initial = recovery.outcomes(acks)
        graph = graph_ids(recovery, old_job, 2)
        live = recovery.cli("savepoint", old_job)
        assert live["state"] == "RUNNING"
        recovery.verify_files(live["path"], state_files=False)
        stopped = recovery.cli("stop", old_job)
        assert stopped["state"] == "FINISHED" and recovery.api.active() == []
        recovery.verify_files(stopped["path"], state_files=False)
        expires_ms = initial[0]["processing_time_ms"] + ttl
        assert recovery.api.job(old_job)["end-time"] < expires_ms
        expires_in = (expires_ms - time.time_ns() // 1_000_000) / 1000
        assert expires_in > 0, "ID must expire after the job has stopped"
        time.sleep(expires_in + 0.1)
        boundary, _ = recovery.traces()
        new_job = recovery.start(snapshot=stopped["path"])
        assert graph_ids(recovery, new_job, 2) == graph
        restored = recovery.api.checkpoints(new_job)["latest"]["restored"]
        assert restored["is_savepoint"]
        rows = [a[0], *b]
        actual = recovery.outcomes(inject(recovery.stack, rows), boundary)
        assert {row["outcome"] for row in actual} == {"accepted"}
        assert actual[0]["processing_time_ms"] >= expires_ms
        assert actual[0]["event_id"] == initial[0]["event_id"]
        recovery.outcomes(inject(recovery.stack, tail()), boundary)
        compared = verify_outputs(recovery, a + rows, rows, boundary)
        assert not {coordinates(row) for row in recovery.trace("outcome", boundary)}.intersection(
            coordinates(row) for row in acks
        )
        recovery.evidence.update(trigger=live, stop=stopped, restored=restored, ttl_ms=ttl,
                                 expired_at_ms=expires_ms, first_sighting=initial[0], after_expiry=actual[0],
                                 verified_outputs=compared)


def test_stateful_rescale_two_four_one(tmp_path: Path) -> None:
    with recovery_stack(tmp_path, FLINK_CHECKPOINT_INTERVAL_MS=MANUAL_INTERVAL) as recovery:
        stack = recovery.stack
        p2 = recovery.start()
        slot_keys = ("taskmanagers", "slots-total", "slots-available")
        used_at_p2 = recovery.api.request("overview")
        assert [used_at_p2[key] for key in slot_keys] == [1, 2, 0]
        graph = graph_ids(recovery, p2, 2)
        a, b = batch(1000), batch(2000)
        a_acks = inject(stack, a)
        two = recovery.outcomes(a_acks)
        a_path = recovery.cli("stop", p2)["path"]
        stack.run("up", "-d", "--no-deps", "--no-recreate", "--scale", "taskmanager=2", "taskmanager", timeout=60)
        capacity = poll(lambda: recovery.api.request("overview"),
                        lambda row: row["taskmanagers"] == 2 and row["slots-available"] == 4,
                        "two TaskManagers with four slots", timeout=85)
        recovery.verify_files(a_path, 2, state_files=False)
        p4_boundary, _ = recovery.traces()
        p4 = recovery.start(4, snapshot=a_path)
        assert graph_ids(recovery, p4, 4) == graph
        used_at_p4 = recovery.api.request("overview")
        assert [used_at_p4[key] for key in slot_keys] == [2, 4, 0]
        managers = {row["taskmanager-id"] for row in recovery.attempts(p4)}
        assert len(managers) == 2
        b_acks = inject(stack, a + b)
        four = recovery.outcomes(b_acks, p4_boundary)
        assert [row["outcome"] for row in four] == ["duplicate"] * len(a) + ["accepted"] * len(b)
        assert {row["keyed_subtask"] for row in four} == {0, 1, 2, 3}
        moved = [after["device_id"] for before, after in zip(two, four[:len(a)], strict=True)
                 if before["keyed_subtask"] != after["keyed_subtask"]]
        assert moved
        recovery.outcomes(inject(stack, tail()), p4_boundary)
        first_comparison = verify_outputs(recovery, a + b, b, p4_boundary)

        # Keep a distinct, open cohort in the second savepoint.
        c, d = batch(81_000), batch(82_000)
        c_acks = inject(stack, c)
        recovery.outcomes(c_acks, p4_boundary)
        c_path = recovery.cli("stop", p4)["path"]
        recovery.collect("after_parallelism_4", p4)
        one_boundary, _ = recovery.traces()
        p1 = recovery.start(1, snapshot=c_path)
        assert graph_ids(recovery, p1, 1) == graph
        used_at_p1 = recovery.api.request("overview")
        assert [used_at_p1[key] for key in slot_keys] == [2, 4, 3]
        one = recovery.outcomes(inject(stack, c + d), one_boundary)
        assert [row["outcome"] for row in one] == ["duplicate"] * len(c) + ["accepted"] * len(d)
        assert {row["keyed_subtask"] for row in one} == {0}
        recovery.outcomes(inject(stack, tail(160_000)), one_boundary)
        second_comparison = verify_outputs(recovery, c + d, d, one_boundary)
        assert not {coordinates(row) for row in recovery.trace("outcome", one_boundary)}.intersection(
            coordinates(row) for row in c_acks
        )
        assert not {coordinates(row) for row in recovery.trace("outcome", p4_boundary)}.intersection(
            coordinates(row) for row in a_acks
        )
        recovery.evidence.update(savepoints=[a_path, c_path], graph_ids=graph, capacity=capacity,
                                 keyed_taskmanagers=sorted(managers), keys_moved=moved,
                                 slots_by_parallelism={
                                     str(n): {key: used[key] for key in slot_keys}
                                     for n, used in [(2, used_at_p2), (4, used_at_p4), (1, used_at_p1)]
                                 },
                                 key_distribution={str(n): dict(Counter(row["keyed_subtask"] for row in rows))
                                                   for n, rows in [(2, two), (4, four[:len(a)]), (1, one[:len(c)])]},
                                 verified_outputs=[first_comparison, second_comparison])
