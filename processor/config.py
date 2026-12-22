"""Configuration shared by the streaming job and submission preflight."""

from collections.abc import Mapping
from dataclasses import dataclass
import os
from pathlib import Path
import re

JOB_NAME = "smart-factory-streaming"
GROUP_ID = "smart-factory-streaming-v1"
TEST_GROUP = re.compile(r"stage(?:5[abc]|6)-test-[a-f0-9]{32}")
STATE_ROOT = Path("/var/lib/flink")
MAX_MILLIS = 2**31 - 1


def integer(env: Mapping[str, str], name: str, default: int, low: int, high: int | None = None) -> int:
    raw = env.get(name, str(default))
    constraint = f"in [{low}, {high}]" if high is not None else f"of at least {low}"
    try:
        value = int(raw)
    except ValueError as error:
        raise ValueError(f"{name} must be an integer {constraint}") from error
    if value < low or (high is not None and value > high):
        raise ValueError(f"{name} must be an integer {constraint}")
    return value


def bootstrap_servers(raw: str) -> str:
    for broker in raw.split(","):
        match = re.fullmatch(r"(?:[a-zA-Z0-9_.-]+|\[[a-fA-F0-9:]+\]):([0-9]{1,5})", broker)
        if not match or not 1 <= int(match[1]) <= 65535:
            raise ValueError("KAFKA_BOOTSTRAP_SERVERS must contain comma-separated host:port pairs")
    return raw


def kafka_topic(env: Mapping[str, str], key: str, default: str) -> str:
    topic = env.get(key, default)
    if not re.fullmatch(r"[a-zA-Z0-9._-]{1,249}", topic) or topic in {".", ".."}:
        raise ValueError(f"{key} must be a Kafka topic name")
    return topic


def snapshot_path(value: str) -> Path:
    # Flink accepts both file:/... and file:///... for local paths.
    raw = re.sub(r"^file:(?://)?(?=/var/)", "", value)
    if not re.fullmatch(r"/var/lib/flink(?:/[a-zA-Z0-9_.-]+)+/?", raw):
        raise ValueError(f"Expected a local path under {STATE_ROOT}, got {value!r}")
    path = Path(raw)
    if {".", ".."}.intersection(raw.split("/")) or not path.resolve().is_relative_to(STATE_ROOT.resolve()):
        raise ValueError(f"Invalid snapshot path: {value!r}")
    return path


@dataclass(frozen=True, slots=True)
class RecoveryConfig:
    interval_ms: int
    timeout_ms: int
    min_pause_ms: int
    tolerable_failures: int
    retained: int
    checkpoints: Path
    savepoints: Path
    restart_attempts: int
    restart_delay_ms: int

    @classmethod
    def from_env(cls, env: Mapping[str, str]) -> "RecoveryConfig":
        checkpoints = snapshot_path(env.get("FLINK_CHECKPOINT_DIR", str(STATE_ROOT / "checkpoints")))
        savepoints = snapshot_path(env.get("FLINK_SAVEPOINT_DIR", str(STATE_ROOT / "savepoints")))
        if (checkpoints.resolve().is_relative_to(savepoints.resolve())
                or savepoints.resolve().is_relative_to(checkpoints.resolve())):
            raise ValueError("Checkpoint and savepoint directories must be separate")
        return cls(
            integer(env, "FLINK_CHECKPOINT_INTERVAL_MS", 5000, 10, MAX_MILLIS),
            integer(env, "FLINK_CHECKPOINT_TIMEOUT_MS", 60000, 10, MAX_MILLIS),
            integer(env, "FLINK_CHECKPOINT_MIN_PAUSE_MS", 1000, 1, MAX_MILLIS),
            integer(env, "FLINK_TOLERABLE_CHECKPOINT_FAILURES", 0, 0, MAX_MILLIS - 1),
            integer(env, "FLINK_CHECKPOINT_RETAINED_COUNT", 2, 1, MAX_MILLIS),
            checkpoints, savepoints,
            integer(env, "FLINK_RESTART_ATTEMPTS", 3, 0, MAX_MILLIS - 1),
            integer(env, "FLINK_RESTART_DELAY_MS", 5000, 1, MAX_MILLIS),
        )

    def storage_options(self) -> dict[str, str]:
        return {
            "execution.checkpointing.dir": self.checkpoints.as_uri(),
            "execution.checkpointing.savepoint-dir": self.savepoints.as_uri(),
            "execution.checkpointing.num-retained": str(self.retained),
        }

    def job_options(self) -> dict[str, str]:
        return {
            "execution.checkpointing.interval": f"{self.interval_ms} ms",
            "execution.checkpointing.timeout": f"{self.timeout_ms} ms",
            "execution.checkpointing.min-pause": f"{self.min_pause_ms} ms",
            "execution.checkpointing.tolerable-failed-checkpoints": str(self.tolerable_failures),
            "restart-strategy.type": "fixed-delay",
            "restart-strategy.fixed-delay.attempts": str(self.restart_attempts),
            "restart-strategy.fixed-delay.delay": f"{self.restart_delay_ms} ms",
        }

    def prepare_storage(self) -> None:
        for directory in (self.checkpoints, self.savepoints):
            directory.mkdir(parents=True, exist_ok=True)
            if not os.access(directory, os.W_OK | os.X_OK):
                raise ValueError(f"Flink cannot write to {directory}")


@dataclass(frozen=True, slots=True)
class JobConfig:
    parallelism: int
    max_parallelism: int
    bootstrap: str
    input_topic: str
    rejected_topic: str
    group: str
    device_count: int
    out_of_order_ms: int
    watermark_interval_ms: int
    idle_ms: int
    recovery: RecoveryConfig
    dedup_ttl_ms: int

    @classmethod
    def from_env(cls, env: Mapping[str, str]) -> "JobConfig":
        max_parallelism = integer(env, "FLINK_MAX_PARALLELISM", 128, 1, 32768)
        group = env.get("FLINK_KAFKA_GROUP_ID", GROUP_ID)
        if not re.fullmatch(r"[a-zA-Z0-9._-]{1,255}", group):
            raise ValueError("FLINK_KAFKA_GROUP_ID must be a nonempty stable Kafka group name")
        input_topic = kafka_topic(env, "KAFKA_TOPIC", "sensor-events")
        rejected_topic = kafka_topic(env, "KAFKA_REJECTED_TOPIC", "sensor-events-rejected")
        if input_topic == rejected_topic:
            raise ValueError("Input and rejected Kafka topics must differ")
        return cls(
            integer(env, "FLINK_PARALLELISM", 2, 1, max_parallelism), max_parallelism,
            bootstrap_servers(env.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")), input_topic, rejected_topic,
            group, integer(env, "DEVICE_COUNT", 20, 1),
            integer(env, "FLINK_OUT_OF_ORDER_MS", 5000, 0, 2147483647),
            integer(env, "FLINK_WATERMARK_INTERVAL_MS", 200, 1, 2147483647),
            integer(env, "FLINK_IDLE_TIMEOUT_MS", 15000, 1, 2147483647),
            RecoveryConfig.from_env(env),
            integer(env, "FLINK_DEDUP_TTL_MS", 120000, 1, 2147483647),
        )


@dataclass(frozen=True, slots=True)
class OffsetRange:
    start: dict[int, int]
    end: dict[int, int]

    @classmethod
    def parse(cls, start: str, end: str) -> "OffsetRange":
        def offsets(value: str) -> dict[int, int]:
            parts: dict[int, int] = {}
            for entry in value.split(";"):
                match = re.fullmatch(r"partition:([0-9]{1,10}),offset:([0-9]{1,19})", entry)
                if not match:
                    raise ValueError("Expected partition:N,offset:N entries joined by semicolons")
                partition, offset = map(int, match.groups())
                if partition in parts or partition >= 2**31 or offset >= 2**63:
                    raise ValueError("Duplicate partition or out-of-range partition/offset")
                parts[partition] = offset
            return parts

        ranges = cls(offsets(start), offsets(end))
        if ranges.start.keys() != ranges.end.keys() or any(ranges.start[p] > ranges.end[p] for p in ranges.start):
            raise ValueError("Supply matching partitions and nondecreasing start/end offsets")
        return ranges

    @staticmethod
    def table_option(offsets: dict[int, int]) -> str:
        return ";".join(f"partition:{p},offset:{offset}" for p, offset in sorted(offsets.items()))


if __name__ == "__main__":
    recovery = RecoveryConfig.from_env(os.environ)
    recovery.prepare_storage()
    for key, value in recovery.storage_options().items():
        print(f"{key}: {value}")
