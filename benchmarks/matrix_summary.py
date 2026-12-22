"""Evaluate recorded runs and export comparable repeat-level summaries."""

import csv
import json
import math
from pathlib import Path
from statistics import median

from benchmarks.model import describe
from benchmarks.stack import atomic, utc


def read_json(path: Path) -> dict:
    return json.loads(path.read_text()) if path.exists() else {}


def rows(path: Path, phase: str | None = None) -> list[dict]:
    if not path.exists():
        return []
    return [row for line in path.read_text().splitlines() if (row := json.loads(line))
            and (phase is None or row.get("phase") == phase)]


def task_gauges(metrics: list[dict]) -> dict:
    gauges = ("busyTimeMsPerSecond", "idleTimeMsPerSecond", "backPressuredTimeMsPerSecond")
    return {name: describe([max(values) for row in metrics if (values := [
                subtask[name] for item in ((row.get("task_metrics") or {}).get("vertices") or {}).values()
                for subtask in item.get("subtasks", []) if subtask.get(name) is not None])])
            for name in gauges}


def growth(values: list[int | None]) -> float | None:
    observed = [value for value in values if value is not None]
    width = len(observed) // 3
    return median(observed[-width:]) - median(observed[:width]) if width else None


def evaluate(directory: Path, gates: dict) -> dict:
    summary = read_json(directory / "summary.json")
    config = read_json(directory / "config.json")
    env = read_json(directory / "environment.json")
    attempts = read_json(directory / "container-environment.json")
    checkpoints = read_json(directory / "final-flink-checkpoints.json").get("data", {})
    recon = read_json(directory / "reconciliation.json")
    producer = summary.get("producer", {}).get("phases", {}).get("measurement", {})
    cadence = rows(directory / "collector-timing.jsonl", "measurement")
    means = {key: describe([row[key] for row in cadence if row.get(key) is not None])
             for key in ("wall_seconds", "host_process_cpu_seconds")}
    lag = rows(directory / "kafka-lag.jsonl", "measurement")
    metrics = rows(directory / "metrics.jsonl", "measurement")
    eligible = summary.get("flink_accepted_interval_samples", 0)
    accepted = summary.get("flink_accepted_events_per_second", {})
    valid = accepted.get("samples", 0)
    complete = sum(len(row.get("partitions", {})) == 6 and row.get("committed_lag_records") is not None for row in lag)
    pending_growth = growth([row.get("source_pending_records") for row in metrics])
    lag_growth = growth([row.get("committed_lag_records") for row in lag])
    gauges = task_gauges(metrics)
    backpressure = gauges["backPressuredTimeMsPerSecond"]["p50"]
    rate = config.get("target_events_per_second")
    actual = producer.get("generation_per_second")
    accepted_p50 = accepted.get("p50")
    cp_counts = checkpoints.get("counts", {})
    checkpoint_flavour = env.get("flink", {})
    jdbc = env.get("postgresql", {})
    images = attempts.get("images", {})
    native = bool(images) and all(image["architecture"] == "arm64" and image["os"] == "linux"
                                  and image["native"] for image in images.values())
    comparable = (native and checkpoint_flavour.get("checkpoint_interval_ms") == 5000 and
                  checkpoint_flavour.get("checkpoint_timeout_ms") == 60000 and
                  jdbc.get("jdbc_batch_size") == 500 and jdbc.get("jdbc_batch_interval_ms") == 500)
    qualified = (valid >= gates["minimum_intervals"] and eligible > 0 and
                 valid / eligible >= gates["minimum_valid_fraction"] and bool(lag) and
                 complete / len(lag) >= gates["minimum_complete_lag_fraction"] and comparable)
    counts = [accepted_p50, actual, rate, pending_growth, lag_growth, backpressure, cp_counts.get("restored")]
    stable = None
    if summary.get("stable") is False:
        stable = False
    elif all(value is not None for value in counts):
        stable = (summary.get("stable") is True and qualified and
                  accepted_p50 >= actual * gates["stable_min_accepted_fraction_of_actual"] and
                  pending_growth <= rate * gates["pending_growth_target_seconds"] and
                  lag_growth <= rate * gates["lag_growth_target_seconds"] and
                  backpressure <= gates["stable_backpressure_median_ms_per_second"] and cp_counts["restored"] == 0)
    per_partition = {}
    for p in range(6):
        per_partition[str(p)] = describe([value for row in lag
                                         if (value := row.get("partitions", {}).get(str(p), {})
                                             .get("committed_lag_records")) is not None])
    return {"stable": stable, "measurement_qualified": bool(qualified),
            "telemetry": {"actual_generation": actual, "ack_rate": producer.get("acknowledged_per_second"),
                          "failed_deliveries": producer.get("failed_total"),
                          "unknown_deliveries": producer.get("unknown_total"),
                          "accepted": accepted, "raw": summary.get("flink_accepted_all_devices_events_per_second"),
                          "valid_intervals": valid, "excluded_intervals": eligible - valid,
                          "finalized": summary.get("accepted_throughput_tumbling_events_per_second"),
                          "lag": summary.get("committed_lag_records"), "per_partition_lag": per_partition,
                          "lag_snapshots": len(lag), "complete_lag_snapshots": complete,
                          "pending": summary.get("flink_source_pending_records"), "task_gauges": gauges,
                          "lag_growth_outer_thirds": lag_growth, "pending_growth_outer_thirds": pending_growth,
                          "latency": summary.get("latency"), "latest_write": summary.get("latest_write_latency_backend"),
                          "checkpoints": cp_counts, "checkpoint_summary": checkpoints.get("summary"),
                          "resources": summary.get("resources_measurement"), "collector_timing": means,
                          "drain": summary.get("drain", {}).get("duration_seconds"),
                          "residual_lag": summary.get("drain", {}).get("residual_kafka_lag", {}).get("committed_lag_records"),
                          "window_conflicts": recon.get("sql", {}).get("window_result_conflicts"),
                          "dlq_reasons": recon.get("dlq", {}).get("reasons"), "native_linux_arm64": native,
                          "versions": env.get("versions"), "images": sorted(images),
                          "reason": summary.get("reason")}}


def flat(row: dict, attempt: dict) -> dict:
    t = attempt["telemetry"]
    latest = (t.get("latency") or {}).get("latest", {})
    windows = (t.get("latency") or {}).get("windows", {})
    return {"order": row["order"], "target_rate": row["target_rate"], "parallelism": row["parallelism"],
            "repeat": row["repeat"], "run_id": attempt["run_id"], "retry_of": attempt["retry_of"],
            **{name: attempt.get(name) for name in ("status", "target_achieved", "stable", "reconciliation_passed")},
            **{name: t.get(name) for name in ("actual_generation", "ack_rate", "failed_deliveries", "unknown_deliveries",
                                             "valid_intervals", "excluded_intervals", "finalized", "drain",
                                             "residual_lag", "window_conflicts")},
            "accepted_p50": t["accepted"].get("p50"), "raw_p50": (t.get("raw") or {}).get("p50"),
            "lag_p50": (t.get("lag") or {}).get("p50"), "lag_max": (t.get("lag") or {}).get("max"),
            "pending_max": (t.get("pending") or {}).get("max"),
            "api_p50_ms": latest.get("latency_ms", {}).get("p50"),
            "api_p95_ms": latest.get("latency_ms", {}).get("p95"),
            "api_p99_ms": latest.get("latency_ms", {}).get("p99"),
            "api_samples": latest.get("outcomes", {}).get("visible", 0) if latest else None,
            "api_timeout": latest.get("outcomes", {}).get("timeout", 0) if latest else None,
            "tumbling_p50_ms": windows.get("tumbling_10s", {}).get("latency_ms", {}).get("p50"),
            "sliding_p50_ms": windows.get("sliding_60s_10s", {}).get("latency_ms", {}).get("p50"),
            "latest_write_p50_ms": (t.get("latest_write") or {}).get("latest_write_latency_p50_ms"),
            **{f"checkpoint_{key}": t["checkpoints"].get(key) for key in ("completed", "failed", "restored")}}


def aggregate(data: list[dict]) -> list[dict]:
    keys = ("actual_generation", "accepted_p50", "raw_p50", "finalized", "api_p50_ms", "api_p95_ms", "api_p99_ms",
            "lag_p50", "lag_max", "pending_max", "tumbling_p50_ms", "sliding_p50_ms", "latest_write_p50_ms",
            "drain", "checkpoint_completed", "checkpoint_failed", "checkpoint_restored")
    result = []
    for rate, parallelism in sorted({(row["target_rate"], row["parallelism"]) for row in data}):
        all_attempts = [row for row in data if (row["target_rate"], row["parallelism"]) == (rate, parallelism)]
        accepted = [row for row in all_attempts if row["status"] == "completed"]
        result.append({"target_rate": rate, "parallelism": parallelism, "attempts": len(all_attempts),
                       "completed": len(accepted), "api_samples": sum(row["api_samples"] or 0 for row in accepted),
                       "api_timeout": sum(row["api_timeout"] or 0 for row in accepted),
                       "run_level_statistics": {
                           key: describe([row[key] for row in accepted if row.get(key) is not None])
                           for key in keys}})
    return result



def group_resources(manifest: dict, rate: int, parallelism: int) -> dict:
    by_service: dict = {}
    for row in manifest["runs"]:
        if (row["target_rate"], row["parallelism"]) != (rate, parallelism):
            continue
        for attempt in row["attempts"]:
            if attempt["status"] != "completed":
                continue
            for service, metrics in (attempt["telemetry"]["resources"] or {}).items():
                collected = by_service.setdefault(service, {})
                for metric, statistics in metrics.items():
                    for stat, value in statistics.items():
                        if value is not None:
                            collected.setdefault(f"{metric}_{stat}", []).append(value)
    return {service: {metric: describe(values) for metric, values in data.items()}
            for service, data in by_service.items()}


def export(directory: Path, manifest: dict) -> None:
    data = [flat(row, attempt) for row in manifest["runs"] for attempt in row["attempts"]
            if "telemetry" in attempt]
    groups = aggregate(data)
    for group in groups:
        group["run_level_resources"] = group_resources(manifest, group["target_rate"], group["parallelism"])
    atomic(directory / "summary.json", {"observed_at": utc(), "attempts": data, "groups": groups})
    if data:
        tmp = directory / "summary.csv.tmp"
        with tmp.open("w", newline="") as stream:
            writer = csv.DictWriter(stream, fieldnames=list(data[0]))
            writer.writeheader()
            writer.writerows(data)
        tmp.replace(directory / "summary.csv")
