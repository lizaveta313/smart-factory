"""Create missing Kafka topics and verify the Stage 4 contract without mutating existing topics."""

from collections.abc import Mapping
from dataclasses import dataclass
import os
import time

from confluent_kafka import KafkaError, KafkaException, TopicCollection
from confluent_kafka.admin import AdminClient, ConfigResource, NewTopic, ResourceType

from .kafka_output import MAIN_TOPIC, bootstrap_servers
from .output import log


@dataclass(frozen=True, slots=True)
class TopicSpec:
    partitions: int
    config: dict[str, str]


TOPICS = {
    MAIN_TOPIC: TopicSpec(6, {
        "min.insync.replicas": "1", "cleanup.policy": "delete", "retention.ms": "86400000",
        "retention.bytes": "268435456", "message.timestamp.type": "LogAppendTime",
    }),
    "sensor-events-rejected": TopicSpec(3, {
        "min.insync.replicas": "1", "cleanup.policy": "delete", "retention.ms": "259200000",
        "retention.bytes": "67108864",
    }),
}
REPLICATION_FACTOR = 1


def initialize(admin: AdminClient, topics: Mapping[str, TopicSpec] = TOPICS) -> None:
    deadline = time.monotonic() + 40

    def remaining() -> float:
        timeout = deadline - time.monotonic()
        if timeout <= 0:
            raise TimeoutError("Kafka topic initialization deadline exceeded")
        return timeout

    existing = admin.list_topics(timeout=min(10, remaining())).topics
    missing = [NewTopic(name, spec.partitions, REPLICATION_FACTOR, config=spec.config)
               for name, spec in topics.items() if name not in existing]
    if missing:
        futures = admin.create_topics(missing, request_timeout=remaining(), operation_timeout=15)
        for name, future in futures.items():
            try:
                future.result(timeout=remaining())
                log("topic_created", topic=name)
            except KafkaException as error:
                if error.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                    raise

    descriptions = admin.describe_topics(TopicCollection(list(topics)), request_timeout=remaining())
    configs = admin.describe_configs([ConfigResource(ResourceType.TOPIC, name) for name in topics],
                                     request_timeout=remaining())
    differences = []
    for resource, future in configs.items():
        name = resource.name
        spec = topics[name]
        description = descriptions[name].result(timeout=remaining())
        replicas = [len(partition.replicas) for partition in description.partitions]
        entries = future.result(timeout=remaining())
        actual = {key: entries[key].value if key in entries else None for key in spec.config}
        log("topic_configuration", topic=name, partitions=len(replicas), replication_factors=replicas, config=actual)
        if len(replicas) != spec.partitions:
            differences.append(f"{name} partition count: expected {spec.partitions}, got {len(replicas)}")
        if any(factor != REPLICATION_FACTOR for factor in replicas):
            differences.append(f"{name} replication factors: expected {REPLICATION_FACTOR}, got {replicas}")
        differences.extend(f"{name} {key}: expected {expected}, got {actual[key]}"
                           for key, expected in spec.config.items() if actual[key] != expected)
    if differences:
        raise ValueError(". ".join(differences))


def main() -> int:
    try:
        initialize(AdminClient({"bootstrap.servers": bootstrap_servers(os.environ), "log_level": 0}))
    except (KafkaException, TimeoutError, ValueError) as error:
        log("kafka_init_error", message=str(error))
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
