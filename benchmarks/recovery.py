"""Measure a planned TaskManager loss using the existing online benchmark."""

import asyncio
from collections import Counter
from datetime import datetime
import json
from pathlib import Path
import re
from subprocess import TimeoutExpired
from time import monotonic, time
from typing import Any

import httpx

from benchmarks.backlog import sliding_check, watermarks_ms
from benchmarks.matrix_summary import rows
from benchmarks.reconcile import DIAGNOSTIC_ROLE
from benchmarks.run import Live, advance, covered
from benchmarks.simulator import ACK_RECORD
from benchmarks.stack import Incomplete, Stack, append, atomic, docker, utc
from producer.catalog import build_catalog


def clock() -> dict:
    return {"observed_at": utc(), "monotonic_seconds": monotonic(), "unix_seconds": time()}


def offset(row: dict, field: str) -> dict[int, int]:
    return {int(p): item[field] for p, item in row.get("partitions", {}).items() if item.get(field) is not None}


def attempts(row: dict, job_id: str) -> dict[tuple[str, int], tuple] | None:
    details = row.get("task_metrics") or {}
    identity = row.get("attempt_identity")
    if details.get("job_id") != job_id or details.get("job_status") != "RUNNING" or not identity or identity[0] != job_id:
        return None
    result = {}
    graph = details.get("vertices", {})
    for vertex in graph.values():
        sub = vertex.get("attempts", [])
        if (len(sub) != vertex["parallelism"] or {item["subtask"] for item in sub} != set(range(len(sub)))
                or any(item["status"] != "RUNNING" or type(item["attempt"]) is not int
                       or not item["taskmanager-id"] for item in sub)):
            return None
        for item in sub:
            result[vertex["vertex_id"], item["subtask"]] = (
                item["attempt"], item["start-time"], item["taskmanager-id"])
    identity_attempts = {(vertex_id, entry[0]): tuple(entry[1:])
                         for vertex_id, entries in identity[3] for entry in entries}
    return result if identity_attempts and all(result.get(key) == value for key, value in identity_attempts.items()) else None


def restored_attempts(before: dict, after: dict | None) -> bool:
    return bool(after and before.keys() == after.keys()
                and all(after[key][0] > value[0] for key, value in before.items()))


def guard_container(state: dict, project: str, service: str, running: bool) -> None:
    if (re.fullmatch(r"[a-f0-9]{64}", state.get("id", "")) is None
            or state.get("project") != project or state.get("service") != service
            or state.get("status") != ("running" if running else "exited")
            or state.get("oom") or state.get("restart_policy") not in {"no", ""}
            or state.get("restart_count") != 0):
        raise Incomplete(f"unexpected {service} ownership, status or restart policy")


def inspect_container(container_id: str) -> dict:
    if not re.fullmatch(r"[a-f0-9]{64}", container_id):
        raise Incomplete("Docker inspection requires a full immutable container ID")
    # Inspect only the fields needed for ownership and fault evidence.
    result = docker("inspect", "--type", "container", "--format",
                    '{{.Id}}|{{index .Config.Labels "com.docker.compose.project"}}|'
                    '{{index .Config.Labels "com.docker.compose.service"}}|{{.State.Status}}|'
                    '{{.State.OOMKilled}}|{{.State.ExitCode}}|{{.HostConfig.RestartPolicy.Name}}|'
                    '{{.RestartCount}}|{{.State.StartedAt}}|{{.State.FinishedAt}}', container_id, timeout=7)
    cid, project, service, status, oom, exit_code, policy, count, started, finished = result.split("|")
    if cid != container_id:
        raise Incomplete("Docker returned a different container ID")
    return {"id": cid, "project": project, "service": service, "status": status, "oom": oom == "true",
            "exit_code": int(exit_code), "restart_policy": policy, "restart_count": int(count),
            "started_at": started, "finished_at": finished}


def sql_snapshot(stack: Stack) -> dict:
    started = clock()
    data = json.loads(stack.sql(f"""
        SET ROLE {DIAGNOSTIC_ROLE};
        SELECT jsonb_build_object(
            'latest', (SELECT coalesce(jsonb_object_agg(device_id, jsonb_build_object(
                'event_id', event_id, 'event_time', event_time, 'published_at', published_at,
                'first_persisted_at', first_persisted_at,
                'sha256', encode(sha256(convert_to(to_jsonb(l)::text, 'UTF8')), 'hex'))), '{{}}')
                FROM equipment_latest l),
            'anomalies', (SELECT coalesce(jsonb_object_agg(jsonb_build_array(device_id,event_id,sensor)::text,
                encode(sha256(convert_to(to_jsonb(a)::text, 'UTF8')), 'hex')), '{{}}') FROM anomalies a),
            'windows', (SELECT coalesce(jsonb_object_agg(jsonb_build_array(device_id,window_kind,window_start)::text,
                encode(sha256(convert_to(to_jsonb(w)::text, 'UTF8')), 'hex')), '{{}}') FROM window_aggregates w),
            'conflicts', (SELECT coalesce(jsonb_agg(to_jsonb(c)), '[]') FROM window_result_conflicts c)
        )""", timeout=10))
    return {"sample_start": started, "sample_end": clock(), **data}


def preserved_sql(before: dict, after: dict) -> dict:
    comparison: dict[str, Any] = {}
    for table in ("anomalies", "windows"):
        missing = [key for key in before[table] if key not in after[table]]
        changed = [key for key, digest in before[table].items()
                   if key in after[table] and after[table][key] != digest]
        comparison[table] = {"before": len(before[table]), "after": len(after[table]),
                             "missing": missing, "changed": changed}
    latest = {"before": len(before["latest"]), "after": len(after["latest"]), "missing": [],
              "regressed": [], "changed_same_event": [], "retained_same_event": 0}
    for key, old in before["latest"].items():
        new = after["latest"].get(key)
        if new is None:
            latest["missing"].append(key)
        elif (new["event_time"], new["event_id"]) < (old["event_time"], old["event_id"]):
            latest["regressed"].append(key)
        elif old["event_id"] == new["event_id"]:
            latest["retained_same_event"] += 1
            if old != new:
                latest["changed_same_event"].append(key)
    comparison["latest"] = latest
    comparison["passed"] = not any(item[key] for name, item in comparison.items()
                                   for key in ("missing", "changed", "regressed", "changed_same_event") if key in item)
    comparison["conflicts_before"] = len(before["conflicts"])
    comparison["conflicts_after"] = len(after["conflicts"])
    return comparison


def durable_drain(metric: dict, lag: dict, end: dict[int, int], identity: Any) -> bool:
    return (bool(identity) and metric.get("attempt_identity") == identity and covered(lag, end)
            and lag.get("committed_lag_records") == 0 and metric.get("source_pending_records") == 0
            and offset(lag, "log_end_offset") == end)


def delivery_audit(path: Path, result: dict, producer: dict, boundaries: list[tuple[str, float]],
                   drift_limit: float = 1.) -> dict:
    delivery = {name: {"acknowledged": 0, "offset_min_inclusive": {}, "offset_max_inclusive": {}}
                for name, _ in boundaries}
    terminal = {key: sum(item[key] for item in producer["phases"].values())
                for key in ("acknowledged_total", "failed_total", "unknown_total", "unsent_total")}
    raw = (path / "producer-acks.bin").read_bytes()
    if not raw or len(raw) % ACK_RECORD.size:
        raise ValueError("missing or truncated producer ACK sidecar")
    ends = {int(p): n for p, n in result["offsets"]["drain_end"].items()}
    seen = {p: bytearray(end) for p, end in ends.items()}
    duplicates, outside = 0, 0
    anchors = []
    initial_clock = None
    max_drift = 0.

    def add(partition: int, position: int) -> None:
        nonlocal duplicates, outside
        if partition not in seen or not 0 <= position < len(seen[partition]):
            outside += 1
        elif seen[partition][position]:
            duplicates += 1
        else:
            seen[partition][position] = 1

    for unix_ns, monotonic_ns, partition, position in ACK_RECORD.iter_unpack(raw):
        stamp = unix_ns / 1e9
        clock_offset = (unix_ns - monotonic_ns) / 1e9
        if initial_clock is None:
            initial_clock = clock_offset
        max_drift = max(max_drift, abs(initial_clock - clock_offset))
        name = next((name for name, lower in reversed(boundaries) if stamp >= lower), boundaries[0][0])
        if not anchors or anchors[-1][0] != name:
            anchors.append((name, unix_ns, monotonic_ns))
        phase = delivery[name]
        phase["acknowledged"] += 1
        minimum, maximum = phase["offset_min_inclusive"], phase["offset_max_inclusive"]
        minimum[partition] = min(minimum.get(partition, position), position)
        maximum[partition] = max(maximum.get(partition, position), position)
        add(partition, position)

    control_rows = rows(path / "control-deliveries.jsonl")
    controls_ok = all(row["offset"] is not None and row["delivery_error"] is None for row in control_rows)
    for row in control_rows:
        if row["offset"] is not None:
            add(row["partition"], row["offset"])
    missing = sum(recs.count(0) for recs in seen.values())
    ack_total = sum(phase["acknowledged"] for phase in delivery.values())
    for phase in delivery.values():
        for key in ("failed_total", "unknown_total", "unsent_total"):
            phase[key] = 0 if terminal[key] == 0 else None
    return {"passed": (not (duplicates or outside or missing) and controls_ok
                       and max_drift <= drift_limit and ack_total == terminal["acknowledged_total"]
                       and all(terminal[key] == 0 for key in ("failed_total", "unknown_total", "unsent_total"))),
            "ack_count": ack_total, "terminal": terminal, "phases_by_callback_utc": delivery,
            "first_callback_per_phase": anchors, "clock_drift_seconds": max_drift,
            "duplicate_coordinates": duplicates, "out_of_range_coordinates": outside,
            "unaccounted_input_offsets": missing, "controls_acknowledged": controls_ok,
            "binary_schema": "Little endian int64 UTC ns, int64 Linux monotonic ns, int8 partition, int64 offset"}


def independent_checks(result: dict, preservation: dict, sliding: dict, delivery: dict) -> dict:
    mismatches = result["mismatches"]
    counter_keys = {"flink_" + key for key in result["flink_counters"]}
    data = {key: count for key, count in mismatches.items() if key not in counter_keys | {"window_result_conflicts"}}
    return {"passed": (not any(data.values()) and preservation["passed"] and sliding["mismatched"] == 0
                       and delivery["passed"]),
            "standard_reconciliation_passed": result["passed"], "data_mismatches": data,
            "counter_mismatches": {key: mismatches[key] for key in sorted(counter_keys)},
            "counter_balance_available": all(row["verification"] for row in result["flink_counters"].values()),
            "window_result_conflicts": mismatches["window_result_conflicts"],
            "sliding_vs_canonical_tumbling": sliding, "canonical_preservation": preservation}


def source_positions(metric: dict) -> dict[int, int]:
    positions = (metric.get("task_metrics") or {}).get("source_last_emitted_offsets_by_subtask", [])
    values: dict[int, list[int]] = {}
    for row in positions:
        for partition, position in (row or {}).items():
            if type(position) is int and position >= 0:
                values.setdefault(int(partition), []).append(position)
    return {p: values[0] for p, values in values.items() if len(values) == 1}


class RecoveryLive(Live):
    @classmethod
    def configure(cls, stack: Stack, retained: dict) -> None:
        overlay = json.loads(stack.overlay.read_text())
        simulator = overlay["services"]["simulator"]
        simulator["environment"]["BENCH_ACK_LOG"] = "/benchmark-evidence/producer-acks.bin"
        simulator["volumes"].append({"type": "bind", "source": str(stack.directory.resolve()),
                                     "target": "/benchmark-evidence", "bind": {"create_host_path": False}})
        atomic(stack.overlay, overlay)
        stack.compose("config", "--quiet")

    def __init__(self, *args: Any) -> None:
        super().__init__(*args)
        self.timing = self.args._timing
        self.inject = self.args._position != "R0"
        self.timeline: dict[str, Any] = {"job_id": self.flink.job_id, "position": self.args._position,
                                        "events": {}, "status": "pending" if self.inject else "baseline"}
        self.events = self.timeline["events"]
        self.initial_clock = clock()
        self.timeline["clock_anchor"] = self.initial_clock
        self.recovered_identity = None
        self.before_sql: dict | None = None
        self.api_rows: list[dict] = []
        self.end_drift: float | None = None
        self.device = build_catalog(self.args.devices)[0].device_id
        self.checkpoint_floor: int | None = None

    def save(self) -> None:
        atomic(self.path / "recovery-timeline.json", self.timeline)

    def mark(self, event: str, sample: dict | None = None, **fields: Any) -> None:
        if event not in self.events:
            self.events[event] = (clock() if sample is None else sample) | fields
            self.save()

    def expected_interruption(self, sampled_at: float) -> bool:
        injected = self.events.get("fault_dispatched")
        stable = self.events.get("stable")
        return bool(injected and injected["monotonic_seconds"] <= sampled_at
                    and (not stable or sampled_at <= stable["monotonic_seconds"]))

    def measurement_started(self) -> None:
        self.tasks.append(asyncio.create_task(self.observe_api()))
        if self.inject:
            self.tasks.append(asyncio.create_task(self.fault_scenario()))

    async def api_probe(self, path: str) -> dict:
        start = clock()
        try:
            response = await self.api.get(path)
            body = response.json()
        except (httpx.HTTPError, ValueError) as error:
            return {"status": None, "error": type(error).__name__, "started": start, "ended": clock()}
        return {"status": response.status_code, "started": start, "ended": clock(),
                "latest": body.get("latest")}

    async def observe_api(self) -> None:
        last_event = None
        while self.phase in {"measurement", "flush", "drain"}:
            started = monotonic()
            result = await asyncio.gather(self.api_probe("/health/live"), self.api_probe("/health/ready"),
                self.api_probe(f"/api/v1/equipment/{self.device}"))
            stamp = clock()
            drift = abs((stamp["unix_seconds"] - self.initial_clock["unix_seconds"])
                        - (stamp["monotonic_seconds"] - self.initial_clock["monotonic_seconds"]))
            self.end_drift = max(drift, self.end_drift or 0.)
            if drift > self.timing["max_clock_drift"]:
                self.fatal = "UTC/monotonic divergence exceeds measurement tolerance"
            live, ready, data = result
            latest = data.get("latest") or {}
            event_id = latest.get("event_id")
            published = latest.get("published_at")
            published_at = datetime.fromisoformat(published).timestamp() if published else None
            changed = event_id is not None and event_id != last_event
            row = {**stamp, "phase": self.phase, "device": self.device, "live": live, "ready": ready,
                   "latest": {key: value for key, value in data.items() if key != "latest"},
                   "event_id": event_id, "published_at": published, "event_time": latest.get("event_time"),
                   "age_seconds": stamp["unix_seconds"] - published_at if published_at is not None else None,
                   "new_event_id": changed, "clock_drift_seconds": drift}
            self.api_rows.append(row)
            append(self.path / "api-freshness.jsonl", row)
            if changed:
                last_event = event_id
                stopped = self.events.get("container_stopped")
                if stopped and published_at is not None and published_at > stopped["unix_seconds"]:
                    self.mark("fresh_api", data["ended"], event_id=event_id, published_at=published)
            await asyncio.sleep(max(0, self.timing["api_health_latest_cadence"] - (monotonic() - started)))

    async def focus(self) -> dict:
        started = clock()
        job_path = self.flink.job
        client = self.flink.client
        job, overview = await asyncio.gather(client.get(job_path), client.get("/overview"), return_exceptions=True)
        row = {**clock(), "observation_start": started,
               "job_status": job.get("state") if isinstance(job, dict) else None,
               "job_id": job.get("jid") if isinstance(job, dict) else None,
               "taskmanagers": overview.get("taskmanagers") if isinstance(overview, dict) else None,
               "slots_total": overview.get("slots-total") if isinstance(overview, dict) else None,
               "errors": [type(result).__name__ for result in (job, overview) if isinstance(result, Exception)]}
        append(self.path / "focused-rest.jsonl", row)
        return row

    def eligible(self, metric: dict, measurement_start: float, identity: Any) -> bool:
        completed = (metric.get("checkpoints") or {}).get("completed") or {}
        if completed.get("latest_ack_timestamp") is None:
            return False
        return (metric.get("attempt_identity") == identity and attempts(metric, self.flink.job_id) is not None
                and (metric.get("checkpoints") or {}).get("restored") is None
                and completed["latest_ack_timestamp"] / 1000 >= measurement_start)

    async def fault_scenario(self) -> None:
        try:
            await self.fault_and_observe()
        except (Incomplete, RuntimeError, httpx.HTTPError, TimeoutExpired, ValueError, KeyError) as error:
            self.timeline.update(status="incomplete", reason=self.stack.scrub(str(error)))
            self.save()

    async def fault_and_observe(self) -> None:
        start, _ = self.measure_seconds
        planned = start + self.timing["first_eligible_fault"]
        cutoff = start + self.timing["injection_cutoff"]
        wall_start = datetime.fromisoformat(self.summary["schedule"]["measurement_start_utc"]).timestamp()
        utc_cut = wall_start + self.timing["first_eligible_fault"]
        await asyncio.sleep(max(0, planned - self.args.metrics_interval - monotonic()))
        inventory = await asyncio.to_thread(self.stack.container_details)
        worker, = [item["container_id"] for item in inventory if item["service"] == "taskmanager"]
        simulator, = [item["container_id"] for item in inventory if item["service"] == "simulator"]
        if self.evidence.manifest.get("ownership") != "exclusive_compose_project":
            raise Incomplete("manifest does not show exclusive Compose ownership")
        identity = next((row["attempt_identity"] for row in self.metrics if row.get("attempt_identity")), None)
        while monotonic() < cutoff:
            row = self.metrics[-1]
            if self.eligible(row, utc_cut, identity):
                await self.inject_fault(row, worker, simulator, cutoff)
                return
            await asyncio.sleep(.2)
        raise Incomplete("no eligible checkpoint and stable RUNNING attempts before the injection cutoff")

    async def inject_fault(self, row: dict, worker: str, simulator: str, cutoff: float) -> None:
        prior = attempts(row, self.flink.job_id)
        self.before_sql, lag, state, producer = await asyncio.gather(
            asyncio.to_thread(sql_snapshot, self.stack), asyncio.to_thread(self.kafka.sample),
            asyncio.to_thread(inspect_container, worker), asyncio.to_thread(inspect_container, simulator))
        atomic(self.path / "postgres-before.json", self.before_sql)
        guard_container(state, self.stack.project, "taskmanager", running=True)
        guard_container(producer, self.stack.project, "simulator", running=True)
        current = await self.focus()
        completed = await self.flink.client.get(self.flink.job + "/checkpoints")
        selected = row["checkpoints"]["completed"]
        old_end = offset(next((x for x in reversed(self.lags)
                               if x.get("monotonic_seconds", 0) < lag["monotonic_seconds"] - .5), {}),
                         "log_end_offset")
        fence = offset(lag, "log_end_offset")
        if (monotonic() >= cutoff or self.fatal or current["job_status"] != "RUNNING"
                or current["job_id"] != self.flink.job_id or current["taskmanagers"] != 1
                or current["slots_total"] != self.args.slots or completed["counts"]["restored"] != 0
                or completed["latest"]["completed"]["id"] < selected["id"]
                or len(fence) != 6 or len(old_end) != 6 or sum(fence.values()) <= sum(old_end.values())):
            raise Incomplete("fault prerequisites changed or were not observed before the cutoff")
        # Freeze the last checkpoint actually known before kill; Flink can still complete
        # a newer in-flight checkpoint before the signal reaches the container.
        pre = {"metric": row, "lag": lag, "taskmanager": state, "producer": producer,
               "qualification_checkpoint": selected, "last_completed_checkpoint": completed["latest"]["completed"],
               "checkpoint_counts": completed["counts"], "focus": current}
        atomic(self.path / "pre-fault.json", pre)
        self.timeline["pre_fault_checkpoint"] = pre["last_completed_checkpoint"]
        self.timeline["injection_offset_seconds"] = monotonic() - self.measure_seconds[0]
        self.mark("fault_dispatched", command="docker container kill --signal SIGKILL", container_id=worker)
        await asyncio.to_thread(docker, "container", "kill", "--signal", "SIGKILL", worker, timeout=10)
        state = await asyncio.to_thread(inspect_container, worker)
        guard_container(state, self.stack.project, "taskmanager", running=False)
        if state["exit_code"] != 137:
            raise Incomplete("TaskManager did not exit with SIGKILL status")
        self.mark("container_stopped", docker=state)
        await self.recover_worker(worker)
        self.checkpoint_floor = pre["last_completed_checkpoint"]["id"]
        await self.observe_recovery(prior, fence, watermarks_ms(row))

    async def recover_worker(self, worker: str) -> None:
        loss_end = self.events["fault_dispatched"]["monotonic_seconds"] + self.timing["worker_loss_deadline_from_fault"]
        while monotonic() < loss_end:
            focus = await self.focus()
            if focus["job_id"] == self.flink.job_id and focus["job_status"] not in (None, "RUNNING"):
                self.mark("job_disruption", focus)
            if focus["taskmanagers"] == 0:
                self.mark("worker_lost", focus)
                state = await asyncio.to_thread(inspect_container, worker)
                guard_container(state, self.stack.project, "taskmanager", running=False)
                self.mark("container_start_dispatched", command="docker container start", container_id=worker)
                await asyncio.to_thread(docker, "container", "start", worker, timeout=12)
                state = await asyncio.to_thread(inspect_container, worker)
                guard_container(state, self.stack.project, "taskmanager", running=True)
                self.mark("container_started", docker=state)
                return
            await asyncio.sleep(max(0, self.timing["focused_cadence"] - (monotonic() - focus["observation_start"]["monotonic_seconds"])))
        raise Incomplete("TaskManager disappearance was not observed within the 75 s deadline")

    async def observe_recovery(self, prior: dict, fence: dict[int, int], marks: list) -> None:
        deadline = self.events["fault_dispatched"]["monotonic_seconds"] + self.timing["full_recovery_deadline_from_fault"]
        stable_rounds = 0
        processed_stamps: set[float] = set()
        catchup_fence = None
        while monotonic() < deadline:
            if "worker_registered" not in self.events or "running" not in self.events:
                focus = await self.focus()
                if focus["taskmanagers"] == 1 and focus["slots_total"] == self.args.slots:
                    self.mark("worker_registered", focus)
                if focus["job_id"] == self.flink.job_id and focus["job_status"] not in (None, "RUNNING"):
                    self.mark("job_disruption", focus)
            metric = self.metrics[-1]
            stamp = metric["monotonic_seconds"]
            if stamp not in processed_stamps and stamp > self.events["container_started"]["monotonic_seconds"]:
                processed_stamps.add(stamp)
                current = attempts(metric, self.flink.job_id)
                if restored_attempts(prior, current):
                    if self.recovered_identity is not None and self.recovered_identity != metric["attempt_identity"]:
                        raise Incomplete("execution attempts changed again after the expected restore")
                    self.recovered_identity = metric["attempt_identity"]
                    observation = {"observed_at": metric["observed_at"], "monotonic_seconds": stamp}
                    self.mark("attempt_changed", observation)
                    self.mark("running", observation)
                    if catchup_fence is None:
                        catchup = await asyncio.to_thread(self.kafka.sample)
                        catchup_fence = offset(catchup, "log_end_offset")
                        if len(catchup_fence) != 6:
                            raise Incomplete("missing partition in catch-up fence")
                        atomic(self.path / "catchup-fence.json", catchup)
                        atomic(self.path / "first-restored-metrics.json", metric)
                    self.recovery_progress(metric, observation, fence)
                    lag = self.lags[-1]
                    checkpoint = "post_restore_checkpoint" in self.events
                    covered_fence = (checkpoint and covered(lag, catchup_fence)
                                     and lag["monotonic_seconds"] >= catchup["monotonic_seconds"])
                    if covered_fence:
                        lag_observation = {"observed_at": lag["observed_at"],
                                           "monotonic_seconds": lag["monotonic_seconds"]}
                        self.mark("caught_up", max((lag_observation, observation),
                                                  key=lambda sample: sample["monotonic_seconds"]))
                    watermark = bool(marks) and None not in marks and advance(watermarks_ms(metric), min(marks))
                    if watermark:
                        self.mark("watermark_at_previous_horizon", observation)
                    low_lag = lag.get("committed_lag_records")
                    pending = metric.get("source_pending_records")
                    steady = (covered_fence and watermark and low_lag is not None and low_lag <= 6000
                              and pending is not None and pending <= 1000)
                    stable_rounds = stable_rounds + 1 if steady else 0
                    required = {"worker_registered", "new_processing", "fresh_api", "restored_checkpoint"}
                    if stable_rounds >= 2 and required <= self.events.keys():
                        self.mark("stable")
                        self.timeline["status"] = "recovered"
                        self.save()
                        return
                else:
                    stable_rounds = 0
            await asyncio.sleep(self.timing["focused_cadence"])
        raise Incomplete("recovery deadline exceeded before full stabilization")

    def recovery_progress(self, metric: dict, observation: dict, fence: dict[int, int]) -> None:
        checkpoints = metric.get("checkpoints") or {}
        restored = checkpoints.get("restored") or {}
        count = (checkpoints.get("counts") or {}).get("restored")
        if count == 1 and restored.get("id", -1) >= self.checkpoint_floor and not restored.get("is_savepoint"):
            self.mark("restored_checkpoint", observation, checkpoint=restored)
        positions = source_positions(metric)
        # Compare exclusive Kafka ends with inclusive last emitted source offsets.
        # A published-after-kill ID visible through PostgreSQL also directly
        # witnesses new processing. The REST counter remains an independent sample.
        rate = metric.get("accepted_events_per_second_all_devices")
        if rate is not None and rate > 0 and any(positions.get(p, -1) >= pos for p, pos in fence.items()):
            self.mark("new_processing", observation, source_positions=positions,
                      accepted_total=metric["accepted_total"], source="Flink REST and Kafka fence")
        elif fresh := self.events.get("fresh_api"):
            witness = max((observation, fresh), key=lambda sample: sample["monotonic_seconds"])
            self.mark("new_processing", witness, source="same recovered job and post-stop API event",
                      source_positions=positions, accepted_total=metric["accepted_total"])
        complete = checkpoints.get("completed") or {}
        if (restored.get("restore_timestamp") is not None and complete.get("trigger_timestamp", 0)
                >= restored["restore_timestamp"] and complete.get("id", -1) > restored["id"]):
            self.mark("post_restore_checkpoint", observation, checkpoint=complete)

    def drain_ready(self, metric: dict, lag: dict, end: dict[int, int]) -> bool:
        if "fault_dispatched" not in self.events:
            return (super().drain_ready(metric, lag, end) and lag.get("committed_lag_records") == 0
                    and metric.get("source_pending_records") == 0)
        checkpoints = metric.get("checkpoints") or {}
        return (durable_drain(metric, lag, end, self.recovered_identity)
                and (checkpoints.get("counts") or {}).get("restored") == 1)

    async def verify_results(self, result: dict, window: dict, latest: dict) -> None:
        final = await asyncio.to_thread(sql_snapshot, self.stack)
        atomic(self.path / "postgres-final.json", final)
        if self.before_sql is not None:
            preservation = preserved_sql(self.before_sql, final)
            atomic(self.path / "postgres-preservation.json", preservation)
        else:
            preservation = {"passed": not self.inject, "pre_fault_comparison": None}
        boundaries = [("warmup", datetime.fromisoformat(self.summary["schedule"]["start_utc"]).timestamp()),
                      ("before_failure" if self.inject else "measurement",
                       datetime.fromisoformat(self.summary["schedule"]["measurement_start_utc"]).timestamp())]
        for label, event in (("during_failure", "fault_dispatched"), ("catch_up", "running"),
                             ("restabilizing", "caught_up"), ("stabilized", "stable")):
            if stamp := self.events.get(event):
                # REST samples use host monotonic time and the same host UTC anchor.
                boundaries.append((label, self.initial_clock["unix_seconds"] +
                                   stamp["monotonic_seconds"] - self.initial_clock["monotonic_seconds"]))
        boundaries.append(("flush", datetime.fromisoformat(self.summary["schedule"]["measurement_end_utc_exclusive"]).timestamp()))
        delivery = await asyncio.to_thread(delivery_audit, self.path, result, self.summary["producer"],
                                           sorted(boundaries, key=lambda pair: pair[1]), self.timing["max_clock_drift"])
        atomic(self.path / "producer-delivery-audit.json", delivery)
        sliding = await asyncio.to_thread(sliding_check, self.stack, 20)
        independent = independent_checks(result, preservation, sliding, delivery)
        atomic(self.path / "recovery-reconciliation.json", independent)
        self.summary["recovery_data_passed"] = independent["passed"]
        if not self.inject:
            await super().verify_results(result, window, latest)
        if not independent["passed"]:
            raise Incomplete("independent Kafka/PostgreSQL recovery reconciliation mismatch")
        if self.inject and (self.timeline["status"] != "recovered"
                            or not delivery["phases_by_callback_utc"].get("during_failure", {}).get("acknowledged")):
            raise Incomplete(self.timeline.get("reason", "missing recovery or producer continuity evidence"))

    def summarize(self) -> None:
        super().summarize()
        self.timeline["max_host_clock_drift_seconds"] = self.end_drift
        if self.inject and self.timeline["status"] == "pending":
            self.timeline.update(status="incomplete", reason="recovery observer did not finish")
        self.summary["recovery_status"] = self.timeline["status"]
        if self.inject:
            self.summary["stable"] = None
        self.save()
