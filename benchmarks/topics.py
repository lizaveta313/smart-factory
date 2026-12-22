"""Benchmark-only topic settings with the standard Kafka initializer."""

from dataclasses import replace
import os

from confluent_kafka import KafkaException
from confluent_kafka.admin import AdminClient

from producer.kafka_init import TOPICS, TopicSpec, initialize
from producer.kafka_output import MAIN_TOPIC, bootstrap_servers
from producer.output import log

DLQ = "sensor-events-rejected"


def specifications(retention_bytes: int | None, dlq_retention_bytes: int | None = None) -> dict[str, TopicSpec]:
    topics = TOPICS.copy()
    for name, value in ((MAIN_TOPIC, retention_bytes), (DLQ, dlq_retention_bytes)):
        if value is not None:
            if not 2**20 <= value <= 2**40:
                raise ValueError(f"{name} retention.bytes must be in [1048576, 1099511627776]")
            spec = TOPICS[name]
            topics[name] = replace(spec, config=spec.config | {"retention.bytes": str(value)})
    return topics


def main() -> int:
    try:
        input_bytes = os.environ.get("BENCH_INPUT_RETENTION_BYTES")
        dlq_bytes = os.environ.get("BENCH_DLQ_RETENTION_BYTES")
        admin = AdminClient({"bootstrap.servers": bootstrap_servers(os.environ), "log_level": 0})
        initialize(admin, specifications(int(input_bytes) if input_bytes else None,
                                         int(dlq_bytes) if dlq_bytes else None))
    except (KafkaException, TimeoutError, ValueError) as error:
        log("kafka_init_error", message=str(error))
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
