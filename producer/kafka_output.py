from collections.abc import Callable, Mapping
from dataclasses import dataclass
import re
import time
from typing import Protocol

from confluent_kafka import KafkaError, KafkaException, Message as KafkaMessage, Producer

from .events import Message

MAIN_TOPIC = "sensor-events"
BOOTSTRAP = "kafka:9092"


def bootstrap_servers(env: Mapping[str, str]) -> str:
    servers = env.get("KAFKA_BOOTSTRAP_SERVERS", BOOTSTRAP)
    for address in servers.split(","):
        match = re.fullmatch(r"(?:[a-zA-Z0-9._-]+|\[[0-9A-Fa-f:]+\]):([0-9]{1,5})", address.strip())
        if match is None or not 1 <= int(match[1]) <= 65535:
            raise ValueError("KAFKA_BOOTSTRAP_SERVERS: expected comma-separated host:port entries")
    return servers


def kafka_topic(env: Mapping[str, str]) -> str:
    topic = env.get("KAFKA_TOPIC", MAIN_TOPIC)
    if topic != MAIN_TOPIC:
        raise ValueError(f"KAFKA_TOPIC: expected {MAIN_TOPIC}")
    return topic


@dataclass(frozen=True, slots=True)
class KafkaSettings:
    bootstrap: str
    topic: str
    client_id: str
    linger_ms: int
    message_timeout_ms: int
    queue_max_messages: int
    queue_max_kbytes: int
    flush_timeout: float

    @classmethod
    def from_env(cls, env: Mapping[str, str]) -> "KafkaSettings":
        def integer(name: str, default: int, low: int, high: int) -> int:
            try:
                value = int(env.get(name, str(default)))
                if low <= value <= high:
                    return value
            except ValueError:
                pass
            raise ValueError(f"{name}: expected an integer in [{low}, {high}]")

        client_id = env.get("KAFKA_CLIENT_ID", "smart-factory-simulator")
        if not re.fullmatch(r"[a-zA-Z0-9._-]{1,128}", client_id):
            raise ValueError("KAFKA_CLIENT_ID: expected 1–128 alphanumeric, dot, underscore or dash characters")
        linger = integer("KAFKA_LINGER_MS", 10, 0, 1000)
        timeout = integer("KAFKA_MESSAGE_TIMEOUT_MS", 5000, 1000, 30000)
        if timeout <= linger:
            raise ValueError("KAFKA_MESSAGE_TIMEOUT_MS must exceed KAFKA_LINGER_MS")
        return cls(
            bootstrap_servers(env), kafka_topic(env), client_id, linger, timeout,
            integer("KAFKA_QUEUE_MAX_MESSAGES", 4096, 1, 100000),
            integer("KAFKA_QUEUE_MAX_KBYTES", 4096, 1, 65536),
            integer("KAFKA_FLUSH_TIMEOUT_SECONDS", 6, 1, 30),
        )

    def producer_config(self) -> dict[str, str | int | bool]:
        return {
            "bootstrap.servers": self.bootstrap,
            "client.id": self.client_id,
            "enable.idempotence": True,
            "acks": "all",
            "max.in.flight.requests.per.connection": 5,
            "allow.auto.create.topics": False,
            "partitioner": "murmur2_random",
            "linger.ms": self.linger_ms,
            "batch.num.messages": 1000,
            "batch.size": 131072,
            "compression.type": "lz4",
            "message.timeout.ms": self.message_timeout_ms,
            "queue.buffering.max.messages": self.queue_max_messages,
            "queue.buffering.max.kbytes": self.queue_max_kbytes,
            "log_level": 0,
        }


DeliveryCallback = Callable[[KafkaError | None, KafkaMessage], None]
Audit = Callable[[Message, KafkaMessage], None]


class KafkaClient(Protocol):
    def produce(self, topic: str, *, key: bytes, value: bytes, on_delivery: DeliveryCallback) -> None: ...
    def poll(self, timeout: float) -> int: ...
    def flush(self, timeout: float) -> int: ...


# Explicit broker rejections whose response indicates the batch was refused.
REJECTED = frozenset({KafkaError.MSG_SIZE_TOO_LARGE, KafkaError.RECORD_LIST_TOO_LARGE,
                      KafkaError.INVALID_REQUIRED_ACKS, KafkaError.UNSUPPORTED_FOR_MESSAGE_FORMAT})


class KafkaOutput:
    def __init__(
        self, settings: KafkaSettings, log: Callable[..., None], *, audit: Audit | None = None,
        client: KafkaClient | None = None, monotonic: Callable[[], float] = time.monotonic,
    ) -> None:
        self.settings = settings
        self.log = log
        self.audit = audit
        self.monotonic = monotonic
        self.accepting = True
        self.closed = False
        self.enqueued = self.acknowledged = self.failed = self.unknown = 0
        self.pending = self.pending_peak = self.pending_payload_bytes = self.pending_payload_peak = 0
        self.acknowledged_payload_bytes = self.backpressure = self.callback_errors = self.client_errors = 0
        self.flush_seconds = self.latency_sum = 0.0
        self.latency_count = 0
        self.audit_failed = False
        self.fatal_client_error = False
        try:
            self.client = client if client is not None else Producer(settings.producer_config() | {"error_cb": self._client_error})
        except KafkaException as error:
            raise ValueError(f"Kafka producer initialization failed: {error.args[0].name()}") from error

    def _client_error(self, error: KafkaError) -> None:
        self.client_errors += 1
        if error.fatal():
            self.accepting = False
            self.fatal_client_error = True
        if self.client_errors == 1 or error.fatal():
            self.log("kafka_client_error", code=error.name(), fatal=error.fatal())

    def _deliver(self, original: Message, error: KafkaError | None, result: KafkaMessage) -> None:
        self.pending -= 1
        self.pending_payload_bytes -= len(original.payload)
        if error is not None:
            self.callback_errors += 1
            self.accepting = False
            rejected = error.code() in REJECTED
            if rejected:
                self.failed += 1
            else:
                self.unknown += 1
            if self.callback_errors == 1:
                self.log("kafka_delivery_error", code=error.name(), outcome="failed" if rejected else "unknown")
            return
        self.acknowledged += 1
        self.acknowledged_payload_bytes += len(original.payload)
        latency = result.latency()
        if latency is not None:
            self.latency_sum += latency
            self.latency_count += 1
        if self.audit is not None:
            try:
                self.audit(original, result)
            except OSError:
                self.audit = None
                self.accepting = False
                self.audit_failed = True
                self.log("kafka_audit_error")

    def send(self, message: Message, timeout_seconds: float) -> None:
        key = message.device_id.encode("utf-8")
        deadline = self.monotonic() + timeout_seconds
        backpressured = False

        def delivered(error: KafkaError | None, result: KafkaMessage) -> None:
            self._deliver(message, error, result)

        while self.accepting:
            try:
                self.client.produce(self.settings.topic, key=key, value=message.payload, on_delivery=delivered)
            except BufferError:
                if not backpressured:
                    backpressured = True
                    self.backpressure += 1
                    if self.backpressure == 1:
                        self.log("kafka_backpressure", pending=self.pending)
                remaining = deadline - self.monotonic()
                if remaining <= 0:
                    self.accepting = False
                    raise TimeoutError("Kafka enqueue wait exhausted") from None
                self.client.poll(min(remaining, 0.1))
                if self.monotonic() >= deadline:
                    self.accepting = False
                    raise TimeoutError("Kafka enqueue wait exhausted") from None
                continue
            except KafkaException as error:
                self.accepting = False
                raise OSError(f"Kafka rejected enqueue: {error.args[0].name()}") from error
            self.enqueued += 1
            self.pending += 1
            self.pending_peak = max(self.pending_peak, self.pending)
            self.pending_payload_bytes += len(message.payload)
            self.pending_payload_peak = max(self.pending_payload_peak, self.pending_payload_bytes)
            return
        raise OSError("Kafka output stopped after a delivery or audit error")

    def poll(self) -> None:
        self.client.poll(0)

    def finish(self) -> None:
        if self.closed:
            return
        started = self.monotonic()
        try:
            self.client.flush(self.settings.flush_timeout)
        finally:
            self.flush_seconds = self.monotonic() - started
            self.unknown += self.pending
            self.pending = self.pending_payload_bytes = 0
            self.closed = True
            self.accepting = False

    def outcome(self, generated: int, elapsed_seconds: float) -> dict[str, int | float]:
        return {
            "enqueued_total": self.enqueued,
            "acknowledged_total": self.acknowledged,
            "failed_total": self.failed,
            "unknown_total": self.unknown,
            "unsent_total": generated - self.enqueued if self.closed else 0,
            "awaiting_enqueue_total": 0 if self.closed else generated - self.enqueued,
            "pending_total": self.pending,
            "kafka_queue_peak": self.pending_peak,
            "kafka_queue_payload_bytes": self.pending_payload_bytes,
            "kafka_queue_payload_peak_bytes": self.pending_payload_peak,
            "acknowledged_payload_bytes": self.acknowledged_payload_bytes,
            "kafka_backpressure_count": self.backpressure,
            "callback_errors_total": self.callback_errors,
            "kafka_client_errors_total": self.client_errors,
            "kafka_client_fatal": int(self.fatal_client_error),
            "kafka_audit_failed": int(self.audit_failed),
            "flush_seconds": round(self.flush_seconds, 6),
            "acknowledged_per_second": round(self.acknowledged / elapsed_seconds, 3) if elapsed_seconds else 0.0,
            "callback_latency_mean_ms": round(1000 * self.latency_sum / self.latency_count, 3) if self.latency_count else 0.0,
            "callback_latency_samples": self.latency_count,
        }
