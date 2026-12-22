"""Read exact Kafka offset ranges from inside the Compose network."""

import argparse
from base64 import b64encode
from collections.abc import Iterator
import json
import os
import time
from uuid import uuid4

from confluent_kafka import Consumer, KafkaException, Message, TopicPartition

from .kafka_init import TOPICS
from .kafka_output import bootstrap_servers, kafka_topic
from .output import log



def watermarks(consumer: Consumer, topic: str, deadline: float) -> dict[int, tuple[int, int]]:
    def remaining() -> float:
        timeout = deadline - time.monotonic()
        if timeout <= 0:
            raise TimeoutError("Kafka watermark lookup timed out")
        return timeout

    metadata = consumer.list_topics(timeout=remaining()).topics.get(topic)
    if metadata is None or metadata.error is not None:
        raise ValueError(f"Kafka topic unavailable: {topic}")
    return {p: consumer.get_watermark_offsets(TopicPartition(topic, p), timeout=remaining())
            for p in sorted(metadata.partitions)}


def require_range(topic: str, broker: dict[int, tuple[int, int]], start: dict[int, int],
                  end: dict[int, int]) -> None:
    if start.keys() != end.keys() or not start.keys() <= broker.keys():
        raise ValueError(f"Kafka {topic} partitions do not cover the required offsets")
    for partition, first in start.items():
        low, high = broker[partition]
        if not low <= first <= end[partition] <= high:
            raise ValueError(f"Kafka {topic} offset range unavailable after drain for partition {partition}: "
                             f"required [{first}, {end[partition]}), available [{low}, {high})")


def parse_offsets(raw: str) -> dict[int, int]:
    values = json.loads(raw)
    if not isinstance(values, dict) or not values:
        raise ValueError("Offsets must be a nonempty JSON object")
    offsets = {int(partition): offset for partition, offset in values.items()}
    if any(p < 0 or type(o) is not int or o < 0 for p, o in offsets.items()):
        raise ValueError("Partitions and offsets must be nonnegative integers")
    if len(offsets) != len(values):
        raise ValueError("Duplicate partition")
    return offsets


def encode(data: bytes | None) -> str | None:
    return b64encode(data).decode("ascii") if data is not None else None


def records(consumer: Consumer, topic: str, start: dict[int, int], end: dict[int, int],
            deadline: float) -> Iterator[Message]:
    if start.keys() != end.keys() or any(end[p] < start[p] for p in start):
        raise ValueError("Start and end must define a valid range for each requested partition")
    positions = {p: offset for p, offset in start.items() if end[p] > offset}
    if not positions:
        return
    consumer.assign([TopicPartition(topic, p, offset) for p, offset in positions.items()])
    while positions:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError(f"Kafka read timed out at offsets {positions}, expected ends {end}")
        message = consumer.poll(min(0.25, remaining))
        if message is None:
            continue
        if message.error() is not None:
            raise KafkaException(message.error())
        p, offset = message.partition(), message.offset()
        if message.topic() != topic or positions.get(p) != offset:
            raise ValueError(f"Unexpected record coordinates: {message.topic()}:{p}:{offset}. Expected {positions}")
        yield message
        if offset + 1 == end[p]:
            consumer.pause([TopicPartition(topic, p)])
            del positions[p]
        else:
            positions[p] = offset + 1


def read(consumer: Consumer, topic: str, start: dict[int, int], end: dict[int, int], deadline: float) -> None:
    for message in records(consumer, topic, start, end, deadline):
        p, offset = message.partition(), message.offset()
        timestamp_type, timestamp_ms = message.timestamp()
        print(json.dumps({
            "topic": topic, "partition": p, "offset": offset, "timestamp_type": timestamp_type,
            "timestamp_ms": timestamp_ms, "key_base64": encode(message.key()),
            "value_base64": encode(message.value()),
        }), flush=True)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--topic", choices=tuple(TOPICS), help="read a verified project topic")
    parser.add_argument("--timeout", type=int, default=20)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("offsets")
    reader = commands.add_parser("read")
    reader.add_argument("start")
    reader.add_argument("end")
    args = parser.parse_args()
    if not 1 <= args.timeout <= 120:
        parser.error("--timeout must be in [1, 120] seconds")
    try:
        topic = args.topic or kafka_topic(os.environ)
        deadline = time.monotonic() + args.timeout
        consumer = Consumer({
            "bootstrap.servers": bootstrap_servers(os.environ), "group.id": f"stage4-diagnostic-{uuid4().hex}",
            "enable.auto.commit": False, "enable.auto.offset.store": False, "auto.offset.reset": "error",
            "allow.auto.create.topics": False, "log_level": 0,
        })
        try:
            if args.command == "offsets":
                print(json.dumps(watermarks(consumer, topic, deadline)))
            else:
                read(consumer, topic, parse_offsets(args.start), parse_offsets(args.end), deadline)
        finally:
            consumer.close()
    except (KafkaException, ValueError, TimeoutError) as error:
        log("kafka_read_error", message=str(error))
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
