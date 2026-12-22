"""Inspect an explicit, finite Kafka offset range from a Compose project."""

import argparse
from base64 import b64decode
from collections import Counter
from dataclasses import dataclass, field
from datetime import datetime
from decimal import Decimal
from hashlib import sha256
import json
import os
from pathlib import Path
import subprocess
from typing import Any
from uuid import UUID

from jsonschema import Draft202012Validator, FormatChecker, ValidationError

from producer.catalog import CONTRACTS

ROOT = CONTRACTS.parent
SCHEMA = json.loads((CONTRACTS / "sensor-event-v1.schema.json").read_text(encoding="utf-8"))
FORMAT_CHECKER = FormatChecker()


@FORMAT_CHECKER.checks("date-time", raises=ValueError)
def check_datetime(value: object) -> bool:
    return not isinstance(value, str) or datetime.fromisoformat(value).utcoffset() is not None


VALIDATOR = Draft202012Validator(SCHEMA, format_checker=FORMAT_CHECKER)


def unique_object(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError("Duplicate JSON property")
    return result


def reject_constant(value: str) -> None:
    raise ValueError(f"Invalid JSON number: {value}")


def validate_payload(payload: bytes) -> dict[str, Any]:
    event = json.loads(payload.decode("utf-8"), parse_float=Decimal, parse_constant=reject_constant,
                       object_pairs_hook=unique_object)
    VALIDATOR.validate(event)
    if UUID(event["event_id"]).version != 5:
        raise ValueError("Expected a UUIDv5 event_id")
    if any(Decimal(value).as_tuple().exponent < -3 for value in event["readings"].values()):
        raise ValueError("Readings must have at most three decimal places")
    return event


@dataclass(frozen=True, slots=True)
class Compose:
    project: str
    env_file: Path = ROOT / ".env.example"
    settings: dict[str, str] = field(default_factory=dict)

    def run(self, *args: str, timeout: int = 45, check: bool = True) -> subprocess.CompletedProcess[str]:
        result = subprocess.run(
            ("docker", "compose", "--env-file", str(self.env_file), "-p", self.project, *args), cwd=ROOT,
            capture_output=True, text=True, timeout=timeout,
            env=os.environ | self.settings | {"COMPOSE_PROJECT_NAME": self.project},
        )
        if check and result.returncode:
            raise RuntimeError(f"Compose {' '.join(args[:2])} exited {result.returncode}\n{result.stderr}\n{result.stdout[-3000:]}")
        return result

    def diagnostic(self, *args: str, timeout: int = 20) -> str:
        return self.run("run", "--rm", "--no-deps", "-T", "--entrypoint", "python3", "producer",
                        "-m", "producer.kafka_read", "--timeout", str(timeout), *args, timeout=timeout + 25).stdout

    def offsets(self, *, timeout: int = 20) -> dict[str, int]:
        watermarks = json.loads(self.diagnostic("offsets", timeout=timeout))
        return {partition: marks[1] for partition, marks in watermarks.items()}

    def records(self, start: str, end: str, *, timeout: int = 20) -> list[dict[str, Any]]:
        return [json.loads(line) for line in self.diagnostic("read", start, end, timeout=timeout).splitlines()]


def coordinates(record: dict[str, Any]) -> tuple[str, int, int]:
    return record["topic"], record["partition"], record["offset"]


def inspect_records(records: list[dict[str, Any]]) -> tuple[dict[str, Any], dict[str, dict[str, Any]]]:
    events: dict[str, dict[str, Any]] = {}
    devices: Counter[str] = Counter()
    partitions: Counter[int] = Counter()
    device_partition: dict[str, int] = {}
    last_offset: dict[int, int] = {}
    latest_time: dict[int, str] = {}
    out_of_order: Counter[int] = Counter()
    total_bytes = key_bytes = 0
    hash_chain = sha256()
    record_hashes = {}
    for record in records:
        topic, partition, offset = coordinates(record)
        if offset <= last_offset.get(partition, -1) or topic != "sensor-events":
            raise ValueError(f"Unexpected Kafka coordinates {topic}:{partition}:{offset}")
        last_offset[partition] = offset
        key = b64decode(record["key_base64"], validate=True)
        payload = b64decode(record["value_base64"], validate=True)
        event = validate_payload(payload)
        event_id, device_id = event["event_id"], event["device_id"]
        if event_id in events or key != device_id.encode("utf-8"):
            raise ValueError(f"Duplicate event_id or mismatched key at {partition}:{offset}")
        if device_partition.setdefault(device_id, partition) != partition:
            raise ValueError(f"Device {device_id} appeared in multiple partitions")
        events[event_id] = event
        devices[device_id] += 1
        partitions[partition] += 1
        event_time = event["event_time"]
        if event_time < latest_time.get(partition, ""):
            out_of_order[partition] += 1
        latest_time[partition] = max(event_time, latest_time.get(partition, ""))
        total_bytes += len(payload)
        key_bytes += len(key)
        record_hashes[(partition, offset)] = sha256(key + b"\x00" + payload).digest()
    for position in sorted(record_hashes):
        hash_chain.update(record_hashes[position])
    return {
        "records": len(records), "unique_event_ids": len(events), "partitions": dict(sorted(partitions.items())),
        "devices": dict(sorted(devices.items())), "device_partition": dict(sorted(device_partition.items())),
        "value_bytes": total_bytes, "key_bytes": key_bytes, "out_of_order": dict(sorted(out_of_order.items())),
        "ordered_key_value_sha256": hash_chain.hexdigest(),
    }, events


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--project", required=True)
    parser.add_argument("--env-file", type=Path, default=ROOT / ".env.example")
    parser.add_argument("--timeout", type=int, default=20)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("offsets")
    inspect = commands.add_parser("inspect")
    inspect.add_argument("start", help="JSON mapping of partition to first offset")
    inspect.add_argument("end", help="JSON mapping of partition to exclusive end offset")
    inspect.add_argument("--records", action="store_true", help="include raw key/value in base64 and Kafka metadata")
    args = parser.parse_args()
    compose = Compose(args.project, args.env_file.resolve())
    try:
        if args.command == "offsets":
            print(json.dumps(compose.offsets(timeout=args.timeout)))
        else:
            records = compose.records(args.start, args.end, timeout=args.timeout)
            summary, _ = inspect_records(records)
            print(json.dumps(summary | ({"raw_records": records} if args.records else {})))
    except (RuntimeError, ValueError, TypeError, ValidationError, subprocess.TimeoutExpired) as error:
        parser.exit(1, f"Kafka diagnostic failed: {error}\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
