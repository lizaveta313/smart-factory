"""Publish diagnostic records with bounded queues and retain verified Kafka fences."""

from collections import Counter
from datetime import datetime, UTC
import json
from pathlib import Path
from time import monotonic
from typing import Callable

from confluent_kafka import KafkaError, Message, Producer, TIMESTAMP_LOG_APPEND_TIME
from confluent_kafka.admin import AdminClient, ConfigResource, ResourceType

from benchmarks.metrics import consumer
from benchmarks.model import partition
from benchmarks.reconciliation_dataset import Reference, Scenario
from benchmarks.stack import Stack
from benchmarks.topics import DLQ, specifications
from processor.models import RawKafkaRecord, Reason, RejectedEvent
from producer.events import Measurement, utc_timestamp
from producer.kafka_output import KafkaSettings, MAIN_TOPIC
from producer.kafka_read import records, require_range, watermarks


class Publisher:
    def __init__(self, stack: Stack, topic: str, guard: Callable[[], None]) -> None:
        self.topic = topic
        self.guard = guard
        config = KafkaSettings.from_env(stack.settings).producer_config()
        config.update({"bootstrap.servers": stack.bootstrap, "message.timeout.ms": 30000})
        if topic == DLQ:
            config["compression.type"] = "none"
        self.client = Producer(config)
        self.sent: Counter[int] = Counter()
        self.total_sent = 0
        self.acked: Counter[int] = Counter()
        self.error: str | None = None

    def send(self, p: int, key: bytes | None, value: bytes, *, publish_ms: int | None = None,
             audit: Callable[[Message], None] | None = None) -> None:
        if self.total_sent % 4096 == 0:
            self.guard()
        if self.error:
            raise RuntimeError(self.error)

        def delivered(error: KafkaError | None, record: Message) -> None:
            if error is not None:
                self.error = f"{self.topic} delivery error {error.name()}"
                return
            if (record.topic(), record.partition(), record.offset()) != (self.topic, p, self.acked[p]):
                self.error = f"ACK fence discontinuity on {self.topic}:{p} at {record.offset()}"
                return
            if publish_ms is not None:
                kind, timestamp = record.timestamp()
                if kind != TIMESTAMP_LOG_APPEND_TIME or timestamp + 2000 < publish_ms:
                    self.error = f"unexpected append timestamp on {self.topic}:{p}:{record.offset()}"
                    return
            self.acked[p] += 1
            if audit is not None:
                audit(record)

        while True:
            try:
                self.client.produce(self.topic, partition=p, key=key, value=value, on_delivery=delivered)
                break
            except BufferError:
                self.guard()
                self.client.poll(.05)
                if self.error:
                    raise RuntimeError(self.error) from None
        self.sent[p] += 1
        self.total_sent += 1
        self.client.poll(0)

    def flush(self) -> None:
        end = monotonic() + 35
        while self.client.flush(.25):
            self.guard()
            if self.error or monotonic() >= end:
                raise RuntimeError(self.error or f"{self.topic} ACK flush timeout")
        if self.error or self.sent != self.acked:
            raise RuntimeError(self.error or f"{self.topic} ACK balance failed")


def offsets(stack: Stack) -> dict[str, dict[int, tuple[int, int]]]:
    client = consumer(stack.bootstrap)
    try:
        deadline = monotonic() + 15
        return {topic: watermarks(client, topic, deadline) for topic in (MAIN_TOPIC, DLQ)}
    finally:
        client.close()


def verify_fences(actual: dict, expected: dict) -> None:
    for topic, fence in expected.items():
        low = dict.fromkeys(fence, 0)
        require_range(topic, actual[topic], low, fence)
        if {p: end for p, (_, end) in actual[topic].items()} != fence:
            raise ValueError(f"{topic} broker end offsets differ from ACK fence")


def actual_topics(stack: Stack) -> dict:
    expected = specifications(stack.args.retention_bytes, stack.args.dlq_retention_bytes)
    admin = AdminClient({"bootstrap.servers": stack.bootstrap, "log_level": 0})
    metadata = admin.list_topics(timeout=10).topics
    results = {}
    futures = admin.describe_configs([ConfigResource(ResourceType.TOPIC, name) for name in expected], request_timeout=10)
    for resource, future in futures.items():
        name = resource.name
        config = future.result(timeout=10)
        keep = expected[name].config.keys() | {"segment.bytes", "segment.ms", "segment.index.bytes",
                                               "compression.type", "message.timestamp.type"}
        result = {key: config[key].value for key in sorted(keep)}
        parts = metadata[name].partitions
        if len(parts) != expected[name].partitions or any(
                len(p.replicas) != 1 or len(p.isrs) != 1 for p in parts.values()):
            raise ValueError(f"Unexpected partition metadata for {name}")
        if any(result[key] != value for key, value in expected[name].config.items()):
            raise ValueError(f"Actual topic config differs for {name}: {result}")
        results[name] = {"partitions": len(parts), "config": result}
    return results


def publish_input(stack: Stack, directory: Path, model: Reference, controls: list[tuple[str, Measurement]],
                  guard: Callable[[], None]) -> tuple[dict, list[dict]]:
    output = Publisher(stack, MAIN_TOPIC, guard)
    final_ids = {d.encode(): str(event.event_id).encode() for d, (event, _) in model.latest.items()}
    keys = {d.encode(): partition(d) for d in model.catalog}
    marker = b',"published_at":"'
    with (directory / "input.jsonl").open("rb") as stream:
        for line in stream:
            key, payload = line.rstrip(b"\n").split(b"\t", 1)
            now = datetime.now(UTC)
            stamp = utc_timestamp(now)
            left, right = payload.split(marker, 1)
            output.send(keys[key], key, left + marker + stamp.encode() + right[len(stamp):],
                        publish_ms=int(now.timestamp() * 1000))
            if key in final_ids and final_ids[key] in left:
                model.published[key.decode()] = stamp
    output.flush()
    main_end = {p: output.acked[p] for p in range(6)}
    control_acks = []
    for kind, event in controls:
        now = datetime.now(UTC)
        if model.latest[event.device_id][0] == event:
            model.published[event.device_id] = utc_timestamp(now)

        def record_ack(record: Message, kind: str = kind, event: Measurement = event) -> None:
            control_acks.append({"kind": kind, "partition": record.partition(), "offset": record.offset(),
                                 "event_id": str(event.event_id), "device_id": event.device_id})

        output.send(keys[event.device_id.encode()], event.device_id.encode(), event.publish(now).payload,
                    publish_ms=int(now.timestamp() * 1000), audit=record_ack)
    output.flush()
    return {"main_end": main_end, "final_end": {p: output.acked[p] for p in range(6)}}, control_acks


def publish_dlq(stack: Stack, spec: Scenario, main_end: dict[int, int],
                guard: Callable[[], None], deadline: float) -> dict:
    output = Publisher(stack, DLQ, guard)
    client = consumer(stack.bootstrap)
    unique: Counter[int] = Counter()
    size_max = 0
    try:
        if spec.reject_every:
            for index, record in enumerate(records(client, MAIN_TOPIC, dict.fromkeys(main_end, 0), main_end, deadline)):
                if index % 4096 == 0:
                    guard()
                if not spec.rejects(record.offset()):
                    continue
                payload = record.value()
                row = json.loads(payload)
                source = RawKafkaRecord(MAIN_TOPIC, record.partition(), record.offset(), record.timestamp()[1],
                                        record.key(), payload)
                envelope = RejectedEvent(source, Reason.TOO_LATE,
                                         "event_time is at or before the current watermark",
                                         row["event_id"], row["device_id"])
                encoded = json.dumps(envelope.as_message(), separators=(",", ":"), ensure_ascii=False).encode()
                size_max = max(size_max, len(encoded))
                unique[record.partition()] += 1
                for _ in range(spec.dlq_passes):
                    output.send(0, None, encoded)
        output.flush()
    finally:
        client.close()
    return {"end": {p: output.acked[p] for p in range(3)}, "source_coordinates_by_partition": dict(unique),
            "max_envelope_bytes": size_max if unique else None}
