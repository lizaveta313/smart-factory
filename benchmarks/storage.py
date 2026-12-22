"""Model retention and disk use for one isolated benchmark project."""

from argparse import Namespace
from collections.abc import Mapping
from math import ceil

from benchmarks.model import CONSERVATIVE_RETENTION_RATE, FULL_REFERENCE_MAX, PARTITIONS
from benchmarks.topics import DLQ, specifications
from producer.kafka_init import TopicSpec
from producer.kafka_output import MAIN_TOPIC
from processor.models import PAYLOAD_LIMIT

MIB = 2**20
GIB = 2**30
READINESS_SECONDS = 55
# Schedule alignment, simulator launch and producer flush after the active phases.
PRODUCER_MARGIN_SECONDS = 16 + 40 + 25
# Compose logs, SQL/REST evidence and shutdown have separate command timeouts.
EXPORT_SECONDS = 240


def retention(args: Namespace, distribution: dict[int, int], record_bytes: int, *,
              restart_attempts: int = 3, retained_checkpoints: int = 2,
              max_sensors: int = 4, topic_specs: Mapping[str, TopicSpec] | None = None) -> dict:
    specs = topic_specs if topic_specs is not None else specifications(args.retention_bytes, args.dlq_retention_bytes)
    horizon = {"readiness": READINESS_SECONDS, "producer_lifecycle_margin": PRODUCER_MARGIN_SECONDS,
               "warmup": args.warmup, "measurement": args.measurement, "drain": args.drain_timeout,
               "reconciliation": args.reconciliation_timeout, "export": EXPORT_SECONDS}
    seconds = sum(horizon.values())
    main_records = args.target_events_per_second * (args.warmup + args.measurement)
    # A probe and a window marker per partition plus the tail budget, rounded up.
    controls = 2 + ceil((args.warmup + args.measurement) / args.probe_period) + args.drain_timeout
    input_records = main_records + PARTITIONS * controls
    catalog_count = sum(distribution.values())
    cycles, remainder = divmod(main_records, catalog_count)
    per_input_partition = {
        p: cycles * count + min(remainder, count) + controls
        for p, count in distribution.items()
    }
    # Keep the existing sampled input margin. The DLQ adds the base64 body,
    # envelope, detail and coordinates. There is no malformed-payload injector.
    overhead = 128
    margin = 2
    input_log_bytes = (record_bytes + overhead) * margin
    dlq_payload_bytes = 4 * ceil(min(record_bytes, PAYLOAD_LIMIT) / 3) + 640
    dlq_log_bytes = (dlq_payload_bytes + overhead) * margin
    passes = 1 + restart_attempts

    def scenario(main_rejected: int) -> dict:
        unique = main_rejected + PARTITIONS * controls
        dlq_records = unique * passes
        dlq_bytes = dlq_records * dlq_log_bytes
        scan = input_records + dlq_records
        return {"unique_dlq_coordinates": unique, "dlq_records_with_replay": dlq_records,
                "dlq_payload_bytes_with_replay": dlq_records * dlq_payload_bytes,
                "dlq_log_bytes_with_replay": dlq_bytes,
                "dlq_even_bytes_per_partition": ceil(dlq_records / specs[DLQ].partitions) * dlq_log_bytes,
                "dlq_concentrated_bytes_per_partition": dlq_bytes,
                "combined_scan_records": scan,
                "minimum_combined_records_per_second": scan / args.reconciliation_timeout}

    expected_fraction = min(1., .10 + args.late_event_probability)
    scenarios = {"expected": scenario(ceil(main_records * expected_fraction)),
                 "conservative": scenario(main_records)}
    profile = args.retention_profile
    if profile == "auto":
        profile = "conservative" if args.target_events_per_second >= CONSERVATIVE_RETENTION_RATE else "expected"
    selected = scenarios[profile]
    needed = {MAIN_TOPIC: max(per_input_partition.values()) * input_log_bytes,
              DLQ: selected["dlq_concentrated_bytes_per_partition"]}

    errors = []
    for name, amount in needed.items():
        config = specs[name].config
        limit = int(config["retention.bytes"])
        time_limit = int(config["retention.ms"])
        if amount >= limit:
            errors.append(f"retention is insufficient for {name}: {profile} requires {amount} bytes on one "
                          f"partition, retention.bytes={limit}; use an isolated override or reduce the cohort")
        if seconds * 1000 >= time_limit:
            errors.append(f"retention is insufficient for {name}: horizon {seconds}s reaches "
                          f"retention.ms={time_limit}")
    warnings = []
    if profile == "expected":
        warnings.append("expected profile uses an empirical natural rejection allowance, not a worst-case bound")
        worst = scenarios["conservative"]["dlq_concentrated_bytes_per_partition"]
        if worst >= int(specs[DLQ].config["retention.bytes"]):
            warnings.append(f"conservative DLQ concentration with replay requires {worst} bytes on one partition")

    # Budget physical writes independently of configured retention ceilings.
    log_bytes = input_records * input_log_bytes + selected["dlq_log_bytes_with_replay"]
    segment_reserve = sum(s.partitions * int(s.config.get("segment.bytes", GIB)) for s in specs.values())
    active_indexes = sum(2 * s.partitions * int(s.config.get("segment.index.bytes", 10 * MIB))
                         for s in specs.values())
    rolled_indexes = ceil(log_bytes / 4096) * 20
    # One snapshot in progress in addition to retained checkpoints.
    checkpoint_bytes = (retained_checkpoints + 1) * (64 * MIB + input_records * 1024)
    window_rows = args.devices * (ceil((args.warmup + args.measurement) / 10) + 2) * 2
    # Worst case for anomaly rows across the simulator's sensors, plus table/index/WAL headroom.
    postgres_bytes = 256 * MIB + (input_records * max_sensors + window_rows + args.devices) * 1024 * 3
    artifact_bytes = 256 * MIB + 2 * ceil(seconds / args.metrics_interval) * 64 * 1024
    free_reserve = 3 * GIB
    vm_bytes = log_bytes + segment_reserve + active_indexes + rolled_indexes + checkpoint_bytes + postgres_bytes
    # One anomaly per generated event. Allow for SQL JSON, decoded rows and both comparison sets.
    analytics_ram = 128 * MIB + (main_records + window_rows) * 2048
    full_reference_ram = min(input_records, FULL_REFERENCE_MAX) * 4096
    return {"profile": profile, "scenarios": scenarios, "errors": errors, "warnings": warnings,
            "exposure_seconds": seconds, "horizon_seconds": horizon,
            "main_records": main_records, "control_records": PARTITIONS * controls,
            "input_records": input_records, "input_records_by_partition": per_input_partition,
            "payload_and_key_bytes_estimate": record_bytes, "dlq_envelope_bytes_estimate": dlq_payload_bytes,
            "input_payload_and_key_total_bytes": input_records * record_bytes,
            "kafka_record_and_batch_overhead_bytes": overhead, "record_size_margin_factor": margin,
            "input_log_bytes_per_record": input_log_bytes, "dlq_log_bytes_per_record": dlq_log_bytes,
            "dlq_passes_including_replay": passes, "flink_restart_attempts": restart_attempts,
            "expected_natural_rejection_fraction": .10,
            "expected_main_rejection_fraction_including_injection": expected_fraction,
            "invalid_events_injected": False, "conservative_covers_any_rejection_reason": True,
            "max_partition_share": max(distribution.values()) / catalog_count,
            "estimated_max_bytes_by_topic_partition": needed,
            "topic_config_verified_during_initialization": {name: spec.config for name, spec in specs.items()},
            "storage_bytes": {"input_and_dlq_log": log_bytes, "kafka_segment_reserve": segment_reserve,
                              "kafka_active_indexes": active_indexes, "kafka_rolled_indexes_envelope": rolled_indexes,
                              "checkpoints": checkpoint_bytes, "postgres_including_wal": postgres_bytes,
                              "reconciliation_and_export_artifacts": artifact_bytes, "minimum_free": free_reserve},
            "host_reconciliation_memory_bytes": {"dlq_coordinate_array": input_records,
                                                  "analytics_and_sql_estimate": analytics_ram,
                                                  "full_reference_estimate": full_reference_ram,
                                                  "working_set_estimate": input_records + analytics_ram + full_reference_ram},
            "docker_disk_budget_bytes": vm_bytes + free_reserve,
            "disk_budget_bytes": vm_bytes + artifact_bytes + free_reserve}


def disk_errors(plan: dict, host_free: int, vm_free: int | None = None) -> list[str]:
    errors = []
    if host_free < plan["disk_budget_bytes"]:
        errors.append(f"free host disk {host_free} bytes below shared backing and artifact budget "
                      f"{plan['disk_budget_bytes']} bytes")
    if vm_free is not None and vm_free < plan["docker_disk_budget_bytes"]:
        errors.append(f"free Docker data disk {vm_free} bytes below experiment budget "
                      f"{plan['docker_disk_budget_bytes']} bytes")
    return errors
