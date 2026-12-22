from __future__ import annotations

import argparse
from collections.abc import Callable
from contextlib import ExitStack
from datetime import UTC, datetime
from importlib.metadata import PackageNotFoundError, version
import json
import os
from pathlib import Path
import signal
import sys
from types import FrameType
from typing import TYPE_CHECKING

from .config import Config, DEMO_RUN_ID
from .events import Message
from .generator import generate
from .output import JsonLinesOutput, log
from .scheduler import Clock, LiveClock, VirtualClock, run

if TYPE_CHECKING:
    from confluent_kafka import Message as KafkaMessage


def positive_int(raw: str) -> int:
    value = int(raw)
    if value <= 0:
        raise argparse.ArgumentTypeError("expected a positive integer")
    return value


def main() -> int:
    parser = argparse.ArgumentParser(description="Generate Smart Factory telemetry as JSON Lines or publish to Kafka.")
    parser.add_argument("--sink", choices=("jsonl", "kafka"), default="jsonl")
    parser.add_argument("--count", type=positive_int, help="stop generation after this many measurements")
    parser.add_argument("--output", type=Path, help="write JSONL to a file (default: stdout)")
    parser.add_argument("--virtual-time", action="store_true", help="use deterministic defaults and virtual time; requires --count")
    parser.add_argument("--probe", action="store_true", help="print the installed confluent-kafka version and exit")
    parser.add_argument("--audit-acks", action="store_true", help="write successful Kafka acknowledgements with original bytes to stdout for a finite test")
    args = parser.parse_args()
    if args.virtual_time and args.count is None:
        parser.error("--virtual-time requires --count")
    if args.sink == "kafka" and (args.virtual_time or args.output is not None):
        parser.error("--sink kafka cannot be combined with --virtual-time or --output")
    if args.audit_acks and (args.sink != "kafka" or args.count is None or args.probe):
        parser.error("--audit-acks requires --sink kafka and --count")

    stopped = False

    def request_stop(_signum: int, _frame: FrameType | None) -> None:
        nonlocal stopped
        stopped = True

    try:
        if args.probe:
            print(version("confluent-kafka"))
            return 0
        config = Config.from_env(os.environ, datetime.now(UTC), args.virtual_time)
        clock = VirtualClock(config.start_time) if args.virtual_time else LiveClock()
        signal.signal(signal.SIGINT, request_stop)
        signal.signal(signal.SIGTERM, request_stop)
        log("started", run_id=str(config.run_id), mode="virtual" if args.virtual_time else "live",
            devices=config.device_count, target_per_second=float(config.rate))
        with ExitStack() as stack:
            if args.sink == "kafka":
                return run_kafka(config, clock, lambda: stopped, args.count, args.audit_acks, stack)
            fd = sys.stdout.fileno()
            if args.output is not None:
                fd = stack.enter_context(args.output.open("xb", buffering=0)).fileno()
            output = JsonLinesOutput(fd)
            stack.callback(output.restore)
            metrics = run(
                config, generate(config), clock, output, lambda: stopped,
                lambda kind, stats: log(kind, **stats), limit=args.count, periodic=not args.virtual_time,
            )
        return int(metrics.unpublished > 0)
    except (ValueError, OSError, OverflowError, ImportError, PackageNotFoundError) as error:
        log("error", message=str(error))
        return 2


def run_kafka(
    config: Config, clock: Clock, stop: Callable[[], bool], limit: int | None,
    audit_enabled: bool, stack: ExitStack,
) -> int:
    from .kafka_output import KafkaOutput, KafkaSettings

    if config.run_id == DEMO_RUN_ID:
        raise ValueError("The fixed demo RUN_ID is reserved for JSONL")
    settings = KafkaSettings.from_env(os.environ)
    audit_output = JsonLinesOutput(sys.stdout.fileno()) if audit_enabled else None
    if audit_output is not None:
        stack.callback(audit_output.restore)

    def audit(original: Message, result: KafkaMessage) -> None:
        if audit_output is None:
            return
        record = {
            "topic": result.topic(), "partition": result.partition(), "offset": result.offset(),
            "key": original.device_id, "payload": original.payload.decode("utf-8"),
        }
        # A diagnostic pipe must never delay delivery callbacks or shutdown.
        audit_output.send(Message(original.device_id, json.dumps(record).encode()), 0)

    output = KafkaOutput(settings, log, audit=audit if audit_enabled else None)
    previous_elapsed = 0.0
    previous_ack = 0
    previous_generated = 0
    active_ack = 0

    def report(kind: str, stats: dict[str, int | float]) -> None:
        nonlocal previous_elapsed, previous_ack, previous_generated, active_ack
        generated = int(stats["generated"])
        generation_seconds = stats["generation_seconds"]
        elapsed = float(stats["elapsed_seconds"]) + output.flush_seconds
        outcomes = output.outcome(generated, elapsed)
        interval = elapsed - previous_elapsed
        if kind == "draining":
            active_ack = output.acknowledged
        details = {name: stats[name] for name in (
            "elapsed_seconds", "generation_seconds", "drain_seconds", "generation_per_second",
            "queue_size", "queue_peak", "backpressure_count",
        )}
        log(
            kind, **details, **outcomes, generated_total=generated, offered_total=stats["offered"],
            anomalies_total=stats["anomalies"], delayed_total=stats["delayed"],
            total_seconds=round(elapsed, 6),
            generation_acknowledged_per_second=round(active_ack / generation_seconds, 3) if generation_seconds else 0,
            generated_per_second_full_run=round(generated / elapsed, 3) if elapsed else 0,
            interval_generated_per_second=round((generated - previous_generated) / interval, 3) if interval else 0,
            interval_acknowledged_per_second=round((output.acknowledged - previous_ack) / interval, 3) if interval else 0,
        )
        previous_elapsed, previous_ack, previous_generated = elapsed, output.acknowledged, generated

    metrics = run(config, generate(config), clock, output, stop, report, limit=limit)
    incomplete = metrics.generated != output.acknowledged or (limit is not None and metrics.generated != limit)
    return int(incomplete or output.audit_failed or output.fatal_client_error)


if __name__ == "__main__":
    sys.exit(main())
