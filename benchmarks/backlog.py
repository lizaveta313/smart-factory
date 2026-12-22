"""Measure the production unbounded job against an isolated, preloaded Kafka backlog."""

import argparse
import asyncio
from collections import Counter
from datetime import UTC, datetime, timedelta
from hashlib import sha256
import json
from pathlib import Path
import re
import signal
from subprocess import TimeoutExpired
from time import monotonic
from typing import Any
from uuid import uuid5

from confluent_kafka import KafkaException, TIMESTAMP_LOG_APPEND_TIME
import httpx

from benchmarks.admission import require_deployed_runtime, runtime_images, IMAGES
from benchmarks.backlog_dataset import distance_ms, logical_record, tail_timestamp
from benchmarks.dlq_diagnostics import rejection_distribution
from benchmarks.metrics import FLINK_ERRORS, FlinkObserver, KafkaObserver, SourceOffsetObserver, consumer
from benchmarks.model import ROOT, Schedule, arguments, controls, describe, partition
from benchmarks.probes import Probes
from benchmarks.reconcile import initialize_sql, reconcile
from benchmarks.reconciliation_kafka import actual_topics, offsets, verify_fences
from benchmarks.run import (EXIT, Live, advance, configuration, covered, environment, estimate, finish, initialize_topics,
                            live_preflight, request_stop)
from benchmarks.stack import Artifacts, Incomplete, Interrupted, Stack, append, atomic, disk_available, utc
from benchmarks.storage import disk_errors
from benchmarks.topics import DLQ
from benchmarks import topology
from processor.models import RawKafkaRecord, ValidatedEvent
from processor.validation import EventValidator
from producer.catalog import build_catalog
from producer.kafka_output import MAIN_TOPIC
from producer.kafka_read import records

ROOT_EVIDENCE = ROOT / ".venv/stage9-evidence/9c3b"
STAMP = re.compile(r"^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{3}Z$")


def utc_millis(stamp: str) -> datetime:
    if not STAMP.fullmatch(stamp):
        raise ValueError("expected exact millisecond UTC timestamp")
    return datetime.fromisoformat(stamp)


def checked_stamp(data: dict, kind: int, append_ms: int) -> tuple[datetime, datetime]:
    event = utc_millis(data["event_time"])
    published = utc_millis(data["published_at"])
    broker = datetime.fromtimestamp(append_ms / 1000, UTC)
    allowance = timedelta(seconds=2)
    if kind != TIMESTAMP_LOG_APPEND_TIME or event > published + allowance or published > broker + allowance:
        raise ValueError("the event violates the Kafka LogAppendTime clock skew contract")
    return event, published


def phase_for_offset(schedule: Schedule, event: datetime, offset: int, warmup_end: int) -> str:
    cohort = schedule.cohort(event)
    if (offset < warmup_end) != (cohort == "warmup"):
        raise ValueError("event time and acknowledged offset disagree on the logical phase")
    return cohort


def read_publication(contents: str) -> dict:
    for line in reversed(contents.splitlines()):
        if '"backlog_preparation_finished"' in line:
            report = json.loads(line[line.index("{"):])
            if report["kind"] == "backlog_preparation_finished":
                return report
    raise Incomplete("the bounded preparation process did not confirm delivery")


def verify_publication(stack: Stack, published: dict, schedule: Schedule, seconds: float) -> dict:
    warm = {int(p): count for p, count in published["phases"]["warmup"]["offsets"].items()}
    main = {int(p): count for p, count in published["phases"]["measurement"]["offsets"].items()}
    if warm.keys() != main.keys() or set(main) != set(range(6)) or any(not 0 < warm[p] < main[p] for p in main):
        raise ValueError("every partition must have nonempty warmup and measurement fences")
    expected = {MAIN_TOPIC: main, DLQ: dict.fromkeys(range(3), 0)}
    fence = offsets(stack)
    verify_fences(fence, expected)
    epoch_start = dict.fromkeys(main, 0)
    hashes = {p: sha256() for p in main}
    timestamps: dict[int, dict] = {}
    counts: Counter = Counter()
    devices: Counter = Counter()
    validation = EventValidator(stack.args.devices)
    deadline = monotonic() + seconds
    client = consumer(stack.bootstrap)
    max_size = 0
    schema_samples = 0
    try:
        for record in records(client, MAIN_TOPIC, epoch_start, main, deadline):
            p, index = record.partition(), record.offset()
            kind, append_ms = record.timestamp()
            raw = record.value()
            row = json.loads(raw)
            event, published_at = checked_stamp(row, kind, append_ms)
            phase = phase_for_offset(schedule, event, index, warm[p])
            device = row["device_id"]
            devices[device] += 1
            if (row["schema_version"] != 1 or record.key() != device.encode() or p != partition(device) or
                    row["event_id"] != str(uuid5(stack.args.run_id, f"{device}:{devices[device]}"))):
                raise ValueError("input key, schema, partition or UUID sequence differs")
            event_ms = distance_ms(event, schedule.start)
            if p not in timestamps:
                timestamps[p] = {"first_relative_event_ms": event_ms, "last_relative_event_ms": event_ms,
                                 "first_append_ms": append_ms, "last_append_ms": append_ms,
                                 "event_to_published_ms_min": None, "event_to_published_ms_max": None,
                                 "published_to_append_ms_min": None, "published_to_append_ms_max": None}
            state = timestamps[p]
            if event_ms < state["last_relative_event_ms"] or append_ms < state["last_append_ms"]:
                raise ValueError("input partition has non-monotonic event time or LogAppendTime")
            state.update(last_relative_event_ms=event_ms, last_append_ms=append_ms)
            for metric, ms in (("event_to_published_ms", distance_ms(published_at, event)),
                               ("published_to_append_ms", append_ms - int(published_at.timestamp() * 1000))):
                low, high = state[metric + "_min"], state[metric + "_max"]
                state[metric + "_min"] = ms if low is None else min(low, ms)
                state[metric + "_max"] = ms if high is None else max(high, ms)
            counts[p, phase] += 1
            hashes[p].update(logical_record(device, phase, event_ms, row["device_type"], row["readings"]))
            max_size = max(max_size, len(raw) + len(record.key()))
            if index < 16 or index in (warm[p] - 1, warm[p], main[p] - 1) or index % 4096 == 0:
                validated = validation.validate(RawKafkaRecord(MAIN_TOPIC, p, index, append_ms, record.key(), raw))
                if not isinstance(validated, ValidatedEvent):
                    raise ValueError(f"production validator rejected sampled record: {validated.reason}")
                schema_samples += 1
    finally:
        client.close()
    logical = {str(p): digest.hexdigest() for p, digest in hashes.items()}
    if (logical != published["logical_sha256_by_partition"] or len(devices) != stack.args.devices or
            any(counts[p, "warmup"] != warm[p] or counts[p, "measurement"] != main[p] - warm[p] for p in main)):
        raise ValueError("broker workload differs from publication, UUID or cohort counts")
    return {"start": epoch_start, "warmup_end": warm, "main_end": main, "broker_boundaries": fence,
            "logical_sha256_by_partition": logical, "partition_event_and_append_time": timestamps,
            "device_records": dict(devices), "max_input_payload_and_key_bytes": max_size,
            "checked_with_production_validator": schema_samples, "timestamp_checked_all_records": sum(main.values())}


def watermarks_ms(metric: dict) -> list[int | None]:
    process = ((metric.get("task_metrics") or {}).get("vertices") or {}).get("process-telemetry", {})
    return [task.get("currentInputWatermark") for task in process.get("subtasks", [])]


def checkpoint_covers(metric: dict, lag: dict, fence: dict[int, int], floor: int,
                     minimum_watermark: int | None = None) -> bool:
    checkpoint = ((metric.get("checkpoints") or {}).get("completed") or {}).get("id")
    return (checkpoint is not None and checkpoint > floor and covered(lag, fence) and
            lag.get("committed_lag_records") == 0 and metric.get("received_total") == sum(fence.values()) and
            metric.get("source_pending_records") in (0, None) and
            (minimum_watermark is None or advance(watermarks_ms(metric), minimum_watermark)))


def phase_intervals(metrics: list[dict], lags: list[dict], warm_end: dict[int, int], main_end: dict[int, int],
                    required_wm: int) -> list[dict]:
    selected = []
    witness = None
    previous = None
    for current, lag in zip(metrics, lags):
        epoch = current.get("attempt_identity")
        if not previous or previous.get("attempt_identity") != epoch:
            witness = None
        received = current.get("received_total")
        if (witness is not None and previous and epoch and
                previous["monotonic_seconds"] > witness and received is not None and received < sum(main_end.values())):
            rates = throughput_pair(previous, current)
            if rates and rates["raw_events_per_second"] > 0:
                selected.append(rates)
        previous = current
        if witness is None and epoch and advance(watermarks_ms(current), required_wm) and covered(lag, warm_end):
            # Lag and REST sample times differ. This round is evidence for later rounds only.
            witness = max(lag["monotonic_seconds"], current["monotonic_seconds"])
    return selected


def throughput_pair(left: dict, right: dict) -> dict | None:
    elapsed = right["monotonic_seconds"] - left["monotonic_seconds"]
    if elapsed <= 0 or any(row.get(key) is None for key in ("received_total", "accepted_total") for row in (left, right)):
        return None
    received = right["received_total"] - left["received_total"]
    accepted = right["accepted_total"] - left["accepted_total"]
    if not 0 <= accepted <= received:
        return None
    return {"from_monotonic": left["monotonic_seconds"], "to_monotonic": right["monotonic_seconds"],
            "seconds": elapsed, "received": received, "accepted": accepted,
            "raw_events_per_second": received / elapsed, "accepted_events_per_second": accepted / elapsed}


def sliding_check(stack: Stack, remaining: float) -> dict:
    if remaining <= 0:
        raise TimeoutError("deadline reached before sliding window checks")
    names = ",".join("'" + d.device_id + "'" for d in build_catalog(stack.args.devices))
    return json.loads(stack.sql(f"""
      SET ROLE sf_benchmark_diagnostics;
      WITH expected AS (
        SELECT device_id, window_start - n * interval '10 seconds' AS bucket_start, sum(event_count) AS count
        FROM window_aggregates CROSS JOIN generate_series(0,5) AS n
        WHERE window_kind = 'tumbling_10s' AND device_id IN ({names}) GROUP BY 1, 2
      ), actual AS (
        SELECT device_id, window_start AS bucket_start, event_count AS count, window_end
        FROM window_aggregates WHERE window_kind = 'sliding_60s_10s' AND device_id IN ({names})
      )
      SELECT jsonb_build_object('expected', (SELECT count(*) FROM expected),
        'actual', (SELECT count(*) FROM actual),
        'mismatched', count(*) FILTER (WHERE expected.count IS DISTINCT FROM actual.count
          OR actual.window_end IS DISTINCT FROM expected.bucket_start + interval '60 seconds'))
      FROM expected FULL OUTER JOIN actual USING (device_id, bucket_start)
      """, timeout=remaining))


async def checkpoint_details(observer: FlinkObserver, path: Path, all_vertices: bool = False) -> None:
    snapshot = await observer.client.get(observer.job + "/checkpoints")
    vertex_data = await observer.details()
    focus = [v["vertex_id"] for name, v in vertex_data["vertices"].items()
             if all_vertices or name == "process-telemetry" or name.startswith("Source: factory_raw_kafka[")]
    for item in snapshot.get("history", []):
        if item["status"] != "COMPLETED":
            continue
        endpoint = observer.job + f"/checkpoints/details/{item['id']}"
        detail = await observer.client.get(endpoint)
        tasks = await asyncio.gather(*(observer.client.get(endpoint + f"/subtasks/{vid}") for vid in focus))
        atomic(path / f"completed-checkpoint-{item['id']}.json", {"details": detail, "focused_tasks": tasks})


async def monitor_backlog(stack: Stack, evidence: Artifacts, jid: str, summary: dict, schedule: Schedule,
                          published: dict, verified: dict, submit_start: float, plan: dict) -> None:
    kafka = KafkaObserver(stack.bootstrap, stack.settings["FLINK_KAFKA_GROUP_ID"])
    try:
        async with (httpx.AsyncClient(base_url=stack.address("jobmanager", "8081"), timeout=5, trust_env=False) as rest,
                    httpx.AsyncClient(base_url=stack.address("backend", "8000"), timeout=5, trust_env=False) as api):
            observer = SourceOffsetObserver(rest, jid, evidence.path)
            observations = Probes(stack.bootstrap, api, evidence.path, stack.args.run_id, .25, 16, 8)
            monitor = Live(stack, evidence, api, observer, observations, kafka, summary)
            sample_task = asyncio.create_task(monitor.collect())
            monitor.tasks.append(sample_task)
            readiness = asyncio.create_task(monitor.readiness())
            monitor.tasks.append(readiness)
            reached: dict[str, Any] = {}
            main = verified["main_end"]
            warm = verified["warmup_end"]
            floor_warm = int(schedule.measurement.timestamp() * 1000) - 1
            main_count = sum(main.values())
            job = await observer.client.get(observer.job)
            reached.update(job_running_epoch_ms=job["timestamps"]["RUNNING"], submit_started_monotonic=submit_start)
            main_deadline = submit_start + plan["max_main_processing_seconds"]
            if stack.args.target_events_per_second * (stack.args.warmup + stack.args.measurement) != main_count:
                raise ValueError("the actual main fence differs from the frozen workload")

            def observations_ready() -> tuple[dict, dict] | None:
                if not monitor.metrics or not monitor.lags:
                    return None
                metric, lag = monitor.metrics[-1], monitor.lags[-1]
                received = metric.get("received_total")
                stamp = metric["monotonic_seconds"]
                if received:
                    reached.setdefault("first_observed_received", {"monotonic": stamp, "count": received})
                cp = (metric.get("checkpoints") or {}).get("completed")
                if cp:
                    reached.setdefault("first_observed_completed_checkpoint", cp)
                if advance(watermarks_ms(metric), floor_warm) and covered(lag, warm):
                    reached.setdefault("warmup_fence_first_observed_monotonic", stamp)
                if received == main_count:
                    reached.setdefault("main_received_first_observed_monotonic", stamp)
                if readiness.done() and not readiness.cancelled() and readiness.exception() is None:
                    reached.setdefault("api_and_checkpoint_ready_monotonic", readiness.result()["monotonic_seconds"])
                if checkpoint_covers(metric, lag, main, 0):
                    reached.setdefault("measurement_fence_checkpoint_observed_monotonic", stamp)
                    return metric, lag
                return None

            try:
                monitor.phase = "backlog_processing"
                with evidence.phase("backlog_processing"):
                    last_progress = monotonic()
                    high_water = 0
                    while (ready := observations_ready()) is None:
                        if monitor.metrics:
                            received = monitor.metrics[-1].get("received_total") or 0
                            if received > high_water:
                                last_progress, high_water = monotonic(), received
                        if high_water < main_count and monotonic() - last_progress >= 45:
                            raise Incomplete("no observed backlog input progress for 45 seconds")
                        if monotonic() >= main_deadline:
                            raise Incomplete("main backlog checkpoint fence was not observed within 480 seconds")
                        await monitor.pause(.25)
                    reached["main_checkpoint_id"] = ready[0]["checkpoints"]["completed"]["id"]

                with evidence.phase("backlog_tail_and_drain"):
                    monitor.phase = observations.phase = "drain"
                    _, _, tail, _ = controls(stack.args.devices)
                    for p, device in sorted(tail.items()):
                        observations.send("tail", p, device, tail_timestamp(schedule))
                    if observations.producer.flush(8) or any(row["delivery_error"] or row["offset"] != main[row["partition"]]
                                                               for row in observations.published):
                        raise Incomplete("tail acknowledgement differs from the known main fence")
                    end = await asyncio.to_thread(kafka.ends)
                    if end != {p: stop + 1 for p, stop in main.items()}:
                        raise Incomplete("unexpected physical range after tail")
                    wm = int((schedule.end + timedelta(seconds=50)).timestamp() * 1000) - 1
                    cp_floor = (ready[0]["checkpoints"]["latest_started_id"] or reached["main_checkpoint_id"])
                    tail_start = monotonic()

                    def tail_closed() -> tuple[dict, dict] | None:
                        metric, lag = monitor.metrics[-1], monitor.lags[-1]
                        checkpoint = metric.get("checkpoints") or {}
                        if advance(watermarks_ms(metric), wm) and "tail_watermark_checkpoint_floor" not in reached:
                            reached["tail_watermark_checkpoint_floor"] = max(cp_floor, checkpoint.get("latest_started_id") or cp_floor)
                        later = reached.get("tail_watermark_checkpoint_floor")
                        if (later is not None and checkpoint_covers(metric, lag, end, later, wm) and
                                readiness.done() and readiness.exception() is None):
                            return metric, lag
                        return None

                    metric, lag = await monitor.until(tail_start + stack.args.drain_timeout, tail_closed,
                        "tail drain lacks closing watermarks, pending/committed coverage or a later completed checkpoint")
                    drained = monotonic()
                    drain = {"completed": True, "duration_seconds": drained - tail_start, "main_end": main,
                             "tail_end": end, "required_watermark_ms": wm, "observed_watermarks_ms": watermarks_ms(metric),
                             "source_pending_records": metric["source_pending_records"], "residual_kafka_lag": lag,
                             "final_checkpoint_id": metric["checkpoints"]["completed"]["id"]}
                    summary["drain"] = drain
                    atomic(evidence.path / "drain.json", drain)
                    reached["drained_monotonic"] = drained
                    reached["api_and_checkpoint_ready_monotonic"] = readiness.result()["monotonic_seconds"]

                epochs = {str(row["attempt_identity"]) for row in monitor.metrics if row.get("attempt_identity")}
                attempts = [item["attempt"] for row in monitor.metrics
                            for vertex in ((row.get("task_metrics") or {}).get("vertices") or {}).values()
                            for item in vertex["attempts"]]
                if (len(epochs) != 1 or not attempts or any(number != 0 for number in attempts) or
                        (metric["checkpoints"]["counts"] or {}).get("restored") != 0):
                    raise Incomplete("processing was not observed in one fresh Flink attempt epoch")

                monitor.phase = "reconciliation"
                with evidence.phase("data_reconciliation"):
                    started = monotonic()
                    baseline = {"attempt_identity": metric["attempt_identity"]}
                    trace: dict = {}
                    # A new group, empty state and attempt 0 establish the zero counter origin.
                    try:
                        result = await asyncio.to_thread(reconcile, stack, schedule, verified["start"], main, end,
                                                         published, observations.published, baseline, metric, trace=trace)
                    except (KafkaException, ValueError, TimeoutError, TimeoutExpired) as error:
                        atomic(evidence.path / "reconciliation.json", {"passed": None, "trace": trace, "error": str(error)})
                        raise Incomplete("reconciliation evidence unavailable") from error
                    atomic(evidence.path / "reconciliation.json", result | {"trace": trace, "counter_origin": "fresh_job_attempt_zero"})
                    if not result["passed"]:
                        raise Incomplete("production reconciliation mismatch")
                    sliding = await asyncio.to_thread(sliding_check, stack, started + 120 - monotonic())
                    atomic(evidence.path / "sliding-window-check.json", sliding)
                    if sliding["mismatched"] or monotonic() >= started + 120:
                        raise Incomplete("sliding coverage mismatch or total deadline exceeded")
                    summary.update(reconciliation_passed=True,
                                   reconciliation_seconds=monotonic() - started, sliding_windows=sliding)
                    actual_offsets = await asyncio.to_thread(offsets, stack)
                    verify_fences(actual_offsets, {MAIN_TOPIC: end, DLQ: result["dlq"]["offsets"]["end"]})
                    atomic(evidence.path / "final-offsets.json", actual_offsets)
                try:
                    distribution = await asyncio.to_thread(rejection_distribution, stack.bootstrap, schedule, result["dlq"],
                                                           monotonic() + 30)
                    atomic(evidence.path / "rejection-distribution.json", distribution)
                except (KafkaException, ValueError, TimeoutError, KeyError) as error:
                    append(evidence.path / "collection-errors.jsonl", {"source": "rejection_distribution",
                           "error": str(error)})
                cohorts = result["cohorts"]
                accepted = sum(row["accepted_vs_tumbling"]["actual"] for row in cohorts.values())
                measurement_finalized = cohorts["measurement"]["accepted_vs_tumbling"]["actual"]
                measured = phase_intervals(monitor.metrics, monitor.lags, warm, main, floor_warm)
                elapsed = drained - submit_start
                summary.update(input_count=main_count, received_main_count=main_count, accepted_main_count=accepted,
                               rejected_main_count=main_count - accepted, accepted_fraction=accepted / main_count,
                               outcome_count_proof=result["flink_counters"], dlq=result["dlq"],
                               startup_to_drained_seconds=elapsed, raw_startup_to_drained_per_second=main_count / elapsed,
                               accepted_startup_to_drained_per_second=accepted / elapsed,
                               finalized_startup_to_drained_per_second=accepted / elapsed,
                               measurement_finalized_count=measurement_finalized, warm_interval_samples=len(measured),
                               warm_measurement_rates=describe([x["accepted_events_per_second"] for x in measured])
                               if len(measured) >= plan["warm_intervals_minimum"] else None)
                atomic(evidence.path / "warmed-intervals.json", measured)
            finally:
                atomic(evidence.path / "backlog-timeline.json", reached)
                for task in monitor.tasks:
                    task.cancel()
                await asyncio.gather(*monitor.tasks, return_exceptions=True)
                summary["resource_samples"] = len(monitor.resources)
                summary["observed_attempt_epochs"] = len(monitor.observed_attempts)
                try:
                    async with asyncio.timeout(15):
                        await checkpoint_details(observer, evidence.path, topology.enabled(stack.args))
                except FLINK_ERRORS as error:
                    append(evidence.path / "collection-errors.jsonl", {"source": "completed_checkpoints", "error": str(error)})
    finally:
        kafka.close()


def run_backlog(spec: dict, plan: dict, *, output: Path | None = None,
                topology_flags: tuple[str, ...] = ()) -> str:
    if output is None:
        output = ROOT_EVIDENCE / "backlog"
    opts = ["--output", str(output), "--parallelism", str(spec["parallelism"]),
            "--target-events-per-second", str(spec["logical_eps"]), "--warmup", str(spec["warmup_seconds"]),
            "--measurement", str(spec["measurement_seconds"]), "--metrics-interval", "4", "--probe-period", "16",
            "--retention-profile", "conservative", "--retention-bytes", "1073741824", "--dlq-retention-bytes", "25769803776"]
    args = arguments(opts + list(topology_flags))
    config = configuration(args) | {"profile": "backlog", "label": spec["label"]}
    evidence = Artifacts(args.output / str(args.run_id), config, None)
    stack = Stack(args, evidence.path)
    topology.apply_process_memory(stack)
    evidence.manifest["taskmanager_topology"] = {"requested": config["taskmanager_topology"]}
    summary = {"run_id": str(args.run_id), "label": spec["label"], "reconciliation_passed": None, "planned": spec}
    owned = False
    jid = None
    status = "incomplete"
    try:
        with evidence.phase("preflight"):
            retained = estimate(stack)
            exposure = {"preparation_and_verification": plan["prep_budget_seconds"], "launch_and_readiness": 55,
                        "main_processing": plan["max_main_processing_seconds"], "tail_drain": args.drain_timeout,
                        "reconciliation": 120, "artifact_export": 240}
            retained.update(exposure_seconds=sum(exposure.values()), horizon_seconds=exposure)
            retained["logical_timeline_seconds"] = args.warmup + args.measurement
            for topic, topic_config in retained["topic_config_verified_during_initialization"].items():
                if int(topic_config["retention.ms"]) <= retained["exposure_seconds"] * 1000:
                    retained["errors"].append(f"{topic} cannot preserve the backlog exposure")
            atomic(evidence.path / "storage-budget.json", retained)
            checks, errors = live_preflight(stack, retained)
            atomic(evidence.path / "environment.json", environment(stack, checks, retained))
            if errors or retained["errors"]:
                raise Incomplete("; ".join(errors + retained["errors"]))
            if runtime_images() != {k: "sha256:" + digest + "|linux/arm64" for k, (_, digest) in IMAGES.items()}:
                raise Incomplete("pinned runtime image mismatch")
            stack.configure()
            if topology.enabled(args):
                evidence.manifest["taskmanager_topology"]["compose"] = topology.verify_compose(stack)
            owned = True
            evidence.manifest["ownership"] = "exclusive_compose_project"
            evidence.save()
        with evidence.phase("infrastructure_and_empty_state"):
            stack.capture("startup.log", "up", "-d", "--no-build", "--pull", "never", "--wait", "--wait-timeout", "130",
                          "postgres", "kafka", "jobmanager", "taskmanager", timeout=155)
            require_deployed_runtime(stack.container_details(), args.limits)
            if topology.enabled(args):
                evidence.manifest["taskmanager_topology"]["actual"] = topology.inspect_workers(stack)
                topology.snapshot_throttling(stack, evidence.manifest["taskmanager_topology"]["actual"]["workers"],
                                             "start")
                evidence.save()
            if errors := disk_errors(retained, disk_available(evidence.path), stack.disk_bytes()):
                raise Incomplete("; ".join(errors))
            stack.capture("database-init.log", "run", "--rm", "--no-deps", "--pull", "never", "-T",
                          "database-init", timeout=65)
            initialize_topics(stack)
            baseline = initialize_sql(stack)
            if baseline["catalog"] != controls(args.devices)[3] or any(value for k, value in baseline.items() if k != "catalog"):
                raise ValueError("initial PostgreSQL state is not empty")
            atomic(evidence.path / "initial-database.json", baseline)
            atomic(evidence.path / "actual-topic-config.json", actual_topics(stack))
            empty = offsets(stack)
            atomic(evidence.path / "initial-offsets.json", empty)
            if any(boundary != (0, 0) for topic in empty.values() for boundary in topic.values()):
                raise ValueError("initial Kafka state is not empty")
        with evidence.phase("backlog_preparation"):
            prepared = monotonic()
            stack.capture("backlog-publisher.log", "run", "--rm", "--no-deps", "--pull", "never",
                          "--entrypoint", "python3", "-T", "simulator", "-m", "benchmarks.backlog_dataset",
                          timeout=plan["prep_budget_seconds"])
            pub = read_publication((evidence.path / "backlog-publisher.log").read_text())
            atomic(evidence.path / "publication.json", pub)
            schedule = Schedule(utc_millis(pub["schedule_start"]), args.warmup, args.measurement)
            verified = verify_publication(stack, pub, schedule, plan["prep_budget_seconds"] - (monotonic() - prepared))
            if verified["max_input_payload_and_key_bytes"] > retained["payload_and_key_bytes_estimate"]:
                raise Incomplete("observed payload exceeds the Kafka storage model")
            atomic(evidence.path / "verified-input.json", verified)
            summary.update(preparation_seconds=monotonic() - prepared, publication_seconds=pub["publication_seconds"])
        with evidence.phase("production_job_submission"):
            stack.capture("backend-startup.log", "up", "-d", "--no-build", "--pull", "never", "--wait",
                          "--wait-timeout", "45", "backend", timeout=55)
            require_deployed_runtime(stack.container_details(), args.limits)
            submit_start = monotonic()
            response = stack.capture("submission.log", "exec", "-T", "jobmanager", "python", "-m", "processor.submit",
                                     "fresh", "--parallelism", str(args.parallelism), timeout=125)
            jid = json.loads(response.splitlines()[-1])["job_id"]
            summary["job_submission_seconds"] = monotonic() - submit_start
            evidence.manifest.update(job_id=jid, resources=stack.inventory())
            evidence.save()
        asyncio.run(monitor_backlog(stack, evidence, jid, summary, schedule, pub, verified, submit_start, plan))
        status = "completed"
    except (ValueError, Incomplete, Interrupted, KafkaException, RuntimeError, OSError, TimeoutError,
            TimeoutExpired, httpx.HTTPError, KeyError) as error:
        summary.update(reason=stack.scrub(str(error)), error_type=type(error).__name__)
    finally:
        summary["status"] = status
        atomic(evidence.path / "summary.json", summary)
        if owned:
            status = finish(stack, evidence, summary, jid, status)
        evidence.manifest.update(status=status, retry_required=status != "completed")
        evidence.save()
    print(json.dumps({"label": spec["label"], "run_id": str(args.run_id), "status": status,
                      "reason": summary.get("reason"), "cleanup": evidence.manifest["cleanup"]}), flush=True)
    return status


def backlog_forecast(root: Path, spec: dict, plan: dict) -> dict | None:
    candidates = []
    for path in root.glob("*/summary.json"):
        row = json.loads(path.read_text())
        planned = row.get("planned", {})
        if (row.get("status") == "completed" and planned.get("logical_eps") == spec["logical_eps"] and
                planned.get("parallelism") == spec["parallelism"] and row["input_count"] < spec["main_records"]):
            candidates.append((path, row))
    if not candidates:
        return None
    path, source = max(candidates, key=lambda item: item[1]["input_count"])
    timeline = json.loads(path.with_name("backlog-timeline.json").read_text())
    elapsed = timeline["main_received_first_observed_monotonic"] - timeline["submit_started_monotonic"]
    startup = source["job_submission_seconds"]
    ratio = spec["main_records"] / source["input_count"]
    forecast = startup + max(0, elapsed - startup) * ratio
    preparation = source["preparation_seconds"] * ratio
    exceeds = forecast > plan["max_main_processing_seconds"] or preparation > plan["prep_budget_seconds"]
    return {"reference_run_id": source["run_id"], "reference_records": source["input_count"],
            "reference_submit_to_received_seconds": elapsed, "planned_records": spec["main_records"],
            "forecast_main_seconds": forecast, "planned_main_limit_seconds": plan["max_main_processing_seconds"],
            "forecast_preparation_seconds": preparation, "planned_preparation_limit_seconds": plan["prep_budget_seconds"],
            "decision": "not_run" if exceeds else "within_processing_budget"}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--from-rung", default="B0")
    parser.add_argument("--through-rung", default="B5")
    ns = parser.parse_args()
    plan = json.loads((ROOT_EVIDENCE / "experiment-plan.json").read_text())["backlog"]
    specs = plan["rungs"]
    labels = [r["label"] for r in specs]
    if ns.from_rung not in labels or ns.through_rung not in labels or labels.index(ns.from_rung) > labels.index(ns.through_rung):
        parser.error("invalid backlog range")
    previous = {row["label"] for f in (ROOT_EVIDENCE / "backlog").glob("*/summary.json")
                if (row := json.loads(f.read_text())).get("status") == "completed"}
    signal.signal(signal.SIGTERM, request_stop)
    signal.signal(signal.SIGINT, request_stop)
    for spec in specs[labels.index(ns.from_rung):labels.index(ns.through_rung) + 1]:
        required = {r["label"] for r in specs if r["main_records"] < spec["main_records"]}
        if not required <= previous:
            parser.error("smaller backlog rungs require successful completion before increasing the workload")
        if spec["main_records"] >= 1_000_000:
            forecast = backlog_forecast(ROOT_EVIDENCE / "backlog", spec, plan)
            if forecast:
                atomic(ROOT_EVIDENCE / "backlog-largest-rung-forecast.json", forecast)
                if forecast["decision"] == "not_run":
                    print(json.dumps(forecast), flush=True)
                    return 0
        status = run_backlog(spec, plan)
        if status != "completed":
            return EXIT["incomplete"]
        previous.add(spec["label"])
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
