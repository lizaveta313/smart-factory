"""Compare a drained Kafka offset range with canonical PostgreSQL results."""

from collections import Counter
from datetime import datetime
from hashlib import sha256
import json
from time import monotonic
from typing import Any
from uuid import UUID, uuid5

from benchmarks.metrics import consumer
from benchmarks.model import FULL_REFERENCE_MAX, RECONCILIATION_SECONDS, Schedule, partition
from benchmarks.stack import Stack, utc
from benchmarks.topics import DLQ
from processor.models import Reason
from producer.catalog import build_catalog
from producer.kafka_output import MAIN_TOPIC
from producer.kafka_read import records, require_range, watermarks

DIAGNOSTIC_ROLE = "sf_benchmark_diagnostics"
REASONS = tuple(Reason)
REASON_CODES = {reason.value: code for code, reason in enumerate(REASONS, 1)}


class Rejections:
    """Exact source coordinates with one byte per offset in the input fence."""

    def __init__(self, start: dict[int, int], end: dict[int, int]) -> None:
        self.start = start
        self.codes = {p: bytearray(end[p] - first) for p, first in start.items()}
        self.reasons: Counter[str] = Counter()
        self.repeated = 0

    def add(self, partition_number: int, offset: int, reason: str) -> bool:
        if reason not in REASON_CODES:
            raise ValueError(f"unexpected DLQ reason: {reason!r}")
        index = offset - self.start[partition_number]
        codes = self.codes[partition_number]
        previous = codes[index]
        code = REASON_CODES[reason]
        if previous:
            self.repeated += 1
            return previous == code
        codes[index] = code
        self.reasons[reason] += 1
        return True

    def get(self, partition_number: int, offset: int) -> str | None:
        code = self.codes[partition_number][offset - self.start[partition_number]]
        return REASONS[code - 1].value if code else None


def initialize_sql(stack: Stack) -> dict:
    stack.sql(f"CREATE ROLE {DIAGNOSTIC_ROLE} NOLOGIN; GRANT USAGE ON SCHEMA public TO {DIAGNOSTIC_ROLE}; "
              f"GRANT SELECT ON equipment, equipment_latest, window_aggregates, anomalies, window_result_conflicts "
              f"TO {DIAGNOSTIC_ROLE}")
    return snapshot(stack)


def snapshot(stack: Stack) -> dict:
    rows = stack.sql(f"""
        SET ROLE {DIAGNOSTIC_ROLE};
        SELECT jsonb_build_object(
            'catalog', (SELECT count(*) FROM equipment),
            'latest', (SELECT count(*) FROM equipment_latest),
            'windows', (SELECT count(*) FROM window_aggregates),
            'anomalies', (SELECT count(*) FROM anomalies),
            'conflicts', (SELECT count(*) FROM window_result_conflicts),
            'tumbling_events', (SELECT coalesce(sum(event_count), 0) FROM window_aggregates
                               WHERE window_kind = 'tumbling_10s')
        )
    """)
    return json.loads(rows)


def timestamp(value: str) -> datetime:
    return datetime.fromisoformat(value)


def window_key(row: dict) -> tuple:
    return (row["device_id"], row["window_kind"], timestamp(row["window_start"]), timestamp(row["window_end"]))


def anomaly_key(row: dict) -> tuple:
    return (row["device_id"], row["event_id"], timestamp(row["event_time"]), row["sensor"],
            row["value"], row["threshold"], row["direction"], row["profile_version"])



def event_digest(event_id: UUID) -> int:
    return int.from_bytes(sha256(event_id.bytes).digest(), "big")


def latest_key(row: dict) -> tuple:
    return (timestamp(row["event_time"]), row["event_id"])


def compare_counts(expected: int, actual: int) -> dict:
    return {"expected": expected, "actual": actual, "unexplained_deficit": max(0, expected - actual),
            "unexplained_surplus": max(0, actual - expected)}


def time_left(deadline: float) -> float:
    seconds = deadline - monotonic()
    if seconds <= 0:
        raise TimeoutError("reconciliation deadline exceeded")
    return seconds


def read_analytics(stack: Stack, devices: dict, full: bool, deadline: float,
                   timing: dict | None = None) -> dict:
    # IDs come exclusively from the built-in catalog.
    identifiers = ",".join("'" + device_id + "'" for device_id in devices)
    stats = ", stats" if full else ""
    only_tumbling = "" if full else " AND window_kind = 'tumbling_10s'"
    latest = "device_id,event_id,event_time,published_at,readings,has_anomaly"
    anomalies = "device_id,event_id,event_time,sensor,value,threshold,direction,profile_version"
    columns = f"device_id,window_kind,window_start,window_end,event_count{stats}"
    started = monotonic()
    output = stack.sql(f"""
        SET ROLE {DIAGNOSTIC_ROLE};
        SELECT jsonb_build_object(
            'latest', (SELECT coalesce(jsonb_agg(to_jsonb(q)), '[]') FROM
                (SELECT {latest} FROM equipment_latest WHERE device_id IN ({identifiers})) q),
            'windows', (SELECT coalesce(jsonb_agg(to_jsonb(q)), '[]') FROM
                (SELECT {columns} FROM window_aggregates WHERE device_id IN ({identifiers}){only_tumbling}) q),
            'anomalies', (SELECT coalesce(jsonb_agg(to_jsonb(q)), '[]') FROM
                (SELECT {anomalies} FROM anomalies WHERE device_id IN ({identifiers})) q),
            'conflicts', (SELECT count(*) FROM window_result_conflicts)
        )
    """, timeout=min(100, time_left(deadline)))
    fetched = monotonic()
    if timing is not None:
        timing["sql_query_and_transport_seconds"] = fetched - started
        timing["sql_json_chars"] = len(output)
    decoded = json.loads(output)
    if timing is not None:
        timing["sql_decode_seconds"] = monotonic() - fetched
    return decoded


def anomalies_for(row: dict, device: Any) -> list[tuple]:
    results = []
    for sensor in device.sensors:
        value = row["readings"][sensor.name]
        if not sensor.minimum <= value <= sensor.maximum:
            below = value < sensor.minimum
            results.append((row["device_id"], row["event_id"], timestamp(row["event_time"]), sensor.name, value,
                            sensor.minimum if below else sensor.maximum, "below" if below else "above",
                            device.profile_version))
    return results


def reconcile(stack: Stack, schedule: Schedule, start: dict[int, int], main_end: dict[int, int],
              final_end: dict[int, int], producer: dict, controls: list[dict], baseline: dict, final: dict,
              *, trace: dict | None = None) -> dict:
    started = monotonic()
    timeout = getattr(stack.args, "reconciliation_timeout", RECONCILIATION_SECONDS)
    deadline = started + timeout
    phase_started = started
    def phase(name: str) -> None:
        nonlocal phase_started
        now = monotonic()
        if trace is not None:
            if "phase" in trace:
                trace["seconds"][trace["phase"]] = now - phase_started
            trace["phase"] = name
        phase_started = now

    if trace is not None:
        trace.update(seconds={}, input_scanned=0, dlq_scanned=0)
    phase("setup_and_offsets")
    devices = {device.device_id: device for device in build_catalog(stack.args.devices)}
    full = sum(final_end[p] - start[p] for p in start) <= FULL_REFERENCE_MAX
    raw_events = []
    received: Counter = Counter()
    accepted: Counter = Counter()
    rejected: Counter = Counter()
    by_partition: dict[str, Counter] = {"warmup": Counter(), "measurement": Counter()}
    counts: Counter = Counter()
    actual_sequences: Counter = Counter()
    fingerprints: Counter = Counter()
    mismatches: Counter = Counter()
    control_acks = {(row["partition"], row["offset"]): row for row in controls if row["offset"] is not None}
    control_seen = set()
    identifiers: dict[str, set] = {}
    latest: dict[str, dict] = {}
    expected_anomalies = set()
    sizes: Counter = Counter()
    kafka = consumer(stack.bootstrap)
    try:
        broker = watermarks(kafka, MAIN_TOPIC, deadline)
        require_range(MAIN_TOPIC, broker, start, final_end)
        dlq = watermarks(kafka, DLQ, deadline)
        dlq_start = dict.fromkeys(dlq, 0)
        dlq_end = {p: end for p, (_, end) in dlq.items()}
        require_range(DLQ, dlq, dlq_start, dlq_end)
        rejections = Rejections(start, final_end)
        dlq_samples = []
        dlq_count = 0
        phase("dlq_scan")
        for record in records(kafka, DLQ, dlq_start, dlq_end, deadline):
            item = json.loads(record.value())
            dlq_count += 1
            if trace is not None and dlq_count % 4096 == 0:
                trace["dlq_scanned"] = dlq_count
            coord = (item["partition"], item["offset"])
            if (item["topic"] != MAIN_TOPIC or type(coord[0]) is not int or type(coord[1]) is not int
                    or coord[0] not in start or not start[coord[0]] <= coord[1] < final_end[coord[0]]):
                mismatches["dlq_outside_input_fence"] += 1
                continue
            if not rejections.add(*coord, item["reason"]):
                mismatches["inconsistent_dlq_reason"] += 1
            if len(dlq_samples) < 30:
                dlq_samples.append({key: item[key] for key in ("topic", "partition", "offset", "reason",
                                                               "event_id", "device_id")})
        dlq_seconds = monotonic() - started
        if trace is not None:
            trace["dlq_scanned"] = dlq_count
        phase("input_scan")
        # A separate consumer drops any buffered records from the preceding assignment.
        kafka.close()
        kafka = consumer(stack.bootstrap)
        for scanned, record in enumerate(records(kafka, MAIN_TOPIC, start, final_end, deadline), 1):
            if trace is not None and scanned % 4096 == 0:
                trace["input_scanned"] = scanned
            p, offset = record.partition(), record.offset()
            coord = (p, offset)
            reason = rejections.get(p, offset)
            control = control_acks.get(coord)
            try:
                row = json.loads(record.value())
                device_id = row["device_id"]
                event_id = row["event_id"]
                event_time = timestamp(row["event_time"])
                key_matches = record.key() == device_id.encode()
            except (TypeError, ValueError, KeyError, AttributeError):
                received["unclassified"] += 1
                if reason:
                    rejected["unclassified"] += 1
                else:
                    mismatches["unattributed_input_record"] += 1
                continue
            if control:
                control_seen.add(coord)
                received[control["kind"]] += 1
                if not key_matches or event_id != control["event_id"] or device_id != control["device_id"]:
                    mismatches["control_content"] += 1
                if reason:
                    rejected[control["kind"]] += 1
                else:
                    accepted[control["kind"]] += 1
                continue
            if device_id not in devices or offset >= main_end[p]:
                mismatches["unknown_control_or_main_past_fence"] += 1
                continue
            try:
                cohort = schedule.cohort(event_time)
            except ValueError:
                mismatches["main_event_time_outside_cohort"] += 1
                continue
            if not key_matches or partition(device_id) != p:
                mismatches["main_key_or_partition"] += 1
            received[cohort] += 1
            sizes[len(record.key() or b"") + len(record.value())] += 1
            by_partition[cohort][p] += 1
            actual_sequences[device_id] += 1
            if full:
                ids = identifiers.setdefault(device_id, set())
                if event_id in ids:
                    mismatches["duplicate_kafka_event_id"] += 1
                ids.add(event_id)
            else:
                fingerprints[device_id] += event_digest(UUID(event_id))
            if reason:
                rejected[cohort] += 1
                continue
            accepted[cohort] += 1
            epoch = int(event_time.timestamp())
            counts[device_id, epoch // 10 * 10] += 1
            if full:
                raw_events.append(row)
            found = anomalies_for(row, devices[device_id])
            expected_anomalies.update(found)
            row["has_anomaly"] = bool(found)
            if device_id not in latest or latest_key(latest[device_id]) < latest_key(row):
                latest[device_id] = row
        if trace is not None:
            trace["input_scanned"] = sum(final_end[p] - start[p] for p in start)
    finally:
        kafka.close()
    input_seconds = monotonic() - started - dlq_seconds
    phase("uuid_expectations")
    for device_id, ids in identifiers.items():
        expected = {str(uuid5(stack.args.run_id, f"{device_id}:{index}"))
                    for index in range(1, actual_sequences[device_id] + 1)}
        mismatches["unexpected_uuid_sequence"] += len(ids ^ expected)
    if not full:
        for device_id, count in actual_sequences.items():
            expected = 0
            for index in range(1, count + 1):
                if index % 4096 == 0:
                    time_left(deadline)
                expected += event_digest(uuid5(stack.args.run_id, f"{device_id}:{index}"))
            mismatches["uuid_fingerprint_by_device"] += int(fingerprints[device_id] != expected)
    mismatches["missing_control_ack_record"] += len(set(control_acks) - control_seen)
    mismatches["unconfirmed_control_delivery"] += len(controls) - len(control_acks)
    mismatches["rejected_control"] += sum(rejected[kind] for kind in ("latest", "window", "tail"))

    sql_started = monotonic()
    phase("sql")
    actual = read_analytics(stack, devices, full, deadline, trace) if trace is not None else (
        read_analytics(stack, devices, full, deadline))
    sql_seconds = monotonic() - sql_started
    phase("comparison")
    actual_tumbling = {(row["device_id"], int(timestamp(row["window_start"]).timestamp())): row["event_count"]
                       for row in actual["windows"] if row["window_kind"] == "tumbling_10s"}
    measurement_epochs = range(int(schedule.measurement.timestamp()), int(schedule.end.timestamp()))
    persisted_measurement = sum(count for (_, epoch), count in actual_tumbling.items() if epoch in measurement_epochs)
    persisted_warmup = sum(count for (_, epoch), count in actual_tumbling.items() if epoch < measurement_epochs.start)
    mismatches["tumbling_keys_or_counts"] += sum(counts.get(key) != actual_tumbling.get(key)
                                                 for key in counts.keys() | actual_tumbling.keys())
    if full:
        from tests.integration.stream_reference import oracle_anomalies, oracle_windows
        expected_windows = {window_key(row): (row["event_count"], row["stats"])
                            for size in (10, 60) for row in oracle_windows(raw_events, size)}
        actual_windows = {window_key(row): (row["event_count"], row["stats"]) for row in actual["windows"]}
        mismatches["window_oracle_keys_or_values"] += sum(expected_windows.get(key) != actual_windows.get(key)
                                                          for key in expected_windows.keys() | actual_windows.keys())
        expected_anomalies = {anomaly_key(row) for row in oracle_anomalies(raw_events)}
    actual_anomalies = {anomaly_key(row) for row in actual["anomalies"]}
    mismatches["anomaly_keys_or_values"] += len(expected_anomalies ^ actual_anomalies)
    actual_latest = {row["device_id"]: row for row in actual["latest"]}
    mismatches["latest_keys"] += len(latest.keys() ^ actual_latest.keys())
    for name in latest.keys() & actual_latest.keys():
        left, right = latest[name], actual_latest[name]
        mismatches["latest_values"] += int(latest_key(left) != latest_key(right) or
                                            timestamp(left["published_at"]) != timestamp(right["published_at"]) or
                                            any(left[key] != right[key] for key in ("readings", "has_anomaly")))
    mismatches["window_result_conflicts"] += actual["conflicts"]

    # Job counters are comparable only across the same verified execution attempts.
    stable_identity = bool(baseline.get("attempt_identity") and
                           baseline["attempt_identity"] == final.get("attempt_identity"))
    inputs = sum(final_end[p] - start[p] for p in start)
    reasons = rejections.reasons
    unique = sum(reasons.values())
    expected_flink = {"received_total": inputs, "accepted_total": sum(accepted.values()),
                      "duplicate_total": 0, "invalid_total": unique - reasons["too_late"],
                      "too_late_total": reasons["too_late"]}
    flink = {}
    core_totals = ("received_total", "accepted_total")
    for key, expected in expected_flink.items():
        a, b = baseline.get(key), final.get(key)
        # The isolated topics are proven empty at the baseline. Untouched Python
        # counters may remain unregistered even at the last REST snapshot.
        actual_count = b - (a or 0) if stable_identity and b is not None else None
        independently_covered = (stable_identity and expected == 0 and key not in core_totals and
                                 all(flink[core]["observed_delta"] == expected_flink[core] for core in core_totals))
        verified = actual_count == expected or (actual_count is None and independently_covered)
        flink[key] = {"expected": expected, "observed_delta": actual_count,
                      "verification": ("rest_counter" if actual_count is not None else
                                       "offset_dlq_and_outcome_balance" if independently_covered else None)}
        mismatches[f"flink_{key}"] += int(not verified)
    unattributed = rejected["unclassified"]
    producer_vs_kafka_total = compare_counts(
        sum(producer["phases"][name]["acknowledged_total"] for name in ("warmup", "measurement")),
        received["warmup"] + received["measurement"] + unattributed,
    )
    mismatches["producer_vs_kafka_total"] += (producer_vs_kafka_total["unexplained_deficit"] +
                                             producer_vs_kafka_total["unexplained_surplus"])
    mismatches["rejected_with_unknown_event_time_cohort"] += unattributed
    cohorts = {}
    for name, count in (("warmup", persisted_warmup), ("measurement", persisted_measurement)):
        stats = producer["phases"][name]
        cohort_delivery = compare_counts(stats["acknowledged_total"], received[name]) if not unattributed else None
        cohorts[name] = {"producer_vs_kafka": cohort_delivery,
                         "accepted_outcomes_inferred_from_offset_and_dlq": accepted[name],
                         "unique_dlq_coordinates": rejected[name],
                         "accepted_vs_tumbling": compare_counts(accepted[name], count),
                         "partition_records": {p: by_partition[name][p] for p in start}}
        if cohort_delivery is not None:
            mismatches[f"producer_vs_kafka_{name}"] += abs(stats["acknowledged_total"] - received[name])
        mismatches[f"accepted_vs_tumbling_{name}"] += abs(accepted[name] - count)
        mismatches[f"unconfirmed_main_{name}"] += stats["generated_total"] - stats["acknowledged_total"]
    total = sum(sizes.values())
    time_left(deadline)
    phase("complete")
    return {"observed_at": utc(), "passed": not any(mismatches.values()), "cohorts": cohorts,
            "mismatches": dict(mismatches), "full_independent_reference": full,
            "producer_vs_kafka_all_main": producer_vs_kafka_total,
            "rejected_unknown_cohort_records": unattributed,
            "event_id_verification": "exact_uuid_set_per_device" if full else "sha256_multiset_sum_per_device",
            "flink_counters": flink, "offsets": {"start": start, "main_flush_end": main_end, "drain_end": final_end},
            "dlq": {"records": dlq_count, "unique_coordinates": unique, "reasons": dict(reasons),
                    "replayed_coordinate_records": rejections.repeated,
                    "offsets": {"start": dlq_start, "end": dlq_end}, "coordinate_samples": dlq_samples},
            "timing_seconds": {"deadline": timeout, "dlq_scan_including_offsets": dlq_seconds,
                               "input_scan": input_seconds, "sql": sql_seconds, "total": monotonic() - started},
            "control_records": {k: received[k] for k in ("latest", "window", "tail")},
            "sql": {"latest_rows": len(actual_latest), "anomaly_rows": len(actual_anomalies),
                    "window_rows": len(actual["windows"]), "expected_anomaly_rows": len(expected_anomalies),
                    "window_result_conflicts": actual["conflicts"]},
            "source_record_key_and_value_bytes": {"samples": total, "min": min(sizes, default=None),
                                                   "max": max(sizes, default=None),
                                                   "mean": sum(size * count for size, count in sizes.items()) / total
                                                   if total else None}}
