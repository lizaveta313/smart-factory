from collections import deque
from dataclasses import replace
from pathlib import Path
import sys
from unittest.mock import Mock

from confluent_kafka import KafkaError
import pytest

from producer import __main__ as cli
from producer.config import Config, DEMO_START
from producer.events import Message
from producer.generator import generate
from producer.kafka_output import DeliveryCallback, KafkaOutput, KafkaSettings
from producer.scheduler import SECOND, VirtualClock, run

SAMPLE = Message("motor-001", b'{"event_id":"test","device_id":"motor-001"}')


class FakeClient:
    def __init__(self) -> None:
        self.attempts: list[tuple[str, bytes, bytes]] = []
        self.callbacks: deque[DeliveryCallback] = deque()
        self.polls: list[float] = []
        self.flushes: list[float] = []
        self.full_attempts = 0
        self.now = 0.0

    def produce(self, topic: str, *, key: bytes, value: bytes, on_delivery: DeliveryCallback) -> None:
        self.attempts.append((topic, key, value))
        if len(self.attempts) <= self.full_attempts:
            raise BufferError
        self.callbacks.append(on_delivery)

    def poll(self, timeout: float) -> int:
        self.polls.append(timeout)
        self.now += timeout
        return 0

    def flush(self, timeout: float) -> int:
        self.flushes.append(timeout)
        self.now += timeout
        return len(self.callbacks)

    def deliver(self, error: KafkaError | None = None) -> None:
        self.callbacks.popleft()(error, Mock(latency=Mock(return_value=0.021)))


def adapter(client: FakeClient, **env: str) -> KafkaOutput:
    return KafkaOutput(KafkaSettings.from_env(env), Mock(), client=client, monotonic=lambda: client.now)


def test_configuration_has_fixed_delivery_guarantees_and_valid_limits() -> None:
    settings = KafkaSettings.from_env({"KAFKA_LINGER_MS": "17", "KAFKA_QUEUE_MAX_MESSAGES": "2",
                                      "KAFKA_QUEUE_MAX_KBYTES": "3", "KAFKA_BOOTSTRAP_SERVERS": "kafka:9092,[::1]:9092"})
    assert settings.producer_config() == {
        "bootstrap.servers": "kafka:9092,[::1]:9092", "client.id": "smart-factory-simulator",
        "enable.idempotence": True, "acks": "all", "max.in.flight.requests.per.connection": 5,
        "allow.auto.create.topics": False, "partitioner": "murmur2_random", "linger.ms": 17,
        "batch.num.messages": 1000, "batch.size": 131072, "compression.type": "lz4", "message.timeout.ms": 5000,
        "queue.buffering.max.messages": 2, "queue.buffering.max.kbytes": 3, "log_level": 0,
    }


@pytest.mark.parametrize("env", [
    {"KAFKA_QUEUE_MAX_MESSAGES": "0"}, {"KAFKA_QUEUE_MAX_KBYTES": "0"},
    {"KAFKA_LINGER_MS": "1000", "KAFKA_MESSAGE_TIMEOUT_MS": "1000"},
    {"KAFKA_MESSAGE_TIMEOUT_MS": "0"}, {"KAFKA_FLUSH_TIMEOUT_SECONDS": "31"},
    {"KAFKA_BOOTSTRAP_SERVERS": "wrong"}, {"KAFKA_BOOTSTRAP_SERVERS": "kafka:99999"},
    {"KAFKA_TOPIC": "sensor-events-rejected"}, {"KAFKA_CLIENT_ID": "contains whitespace"},
])
def test_kafka_settings_reject_invalid_values(env: dict[str, str]) -> None:
    with pytest.raises(ValueError):
        KafkaSettings.from_env(env)


def test_async_results_and_bounded_flush_are_disjoint() -> None:
    client = FakeClient()
    output = adapter(client, KAFKA_FLUSH_TIMEOUT_SECONDS="2")
    for _ in range(4):
        output.send(SAMPLE, 1)
    assert (output.pending, output.enqueued, output.acknowledged) == (4, 4, 0)
    assert not client.flushes
    assert client.attempts[0] == ("sensor-events", b"motor-001", SAMPLE.payload)
    assert client.attempts[0][2] is SAMPLE.payload
    client.deliver()
    client.deliver(KafkaError(KafkaError.MSG_SIZE_TOO_LARGE))
    client.deliver(KafkaError(KafkaError._MSG_TIMED_OUT))
    assert (output.acknowledged, output.failed, output.unknown, output.pending) == (1, 1, 1, 1)
    assert not output.accepting
    output.finish()
    output.finish()
    results = output.outcome(5, 2)
    assert client.flushes == [2]
    assert [results[f"{name}_total"] for name in ("enqueued", "acknowledged", "failed", "unknown", "unsent", "pending")] == [4, 1, 1, 2, 1, 0]
    assert results["kafka_queue_peak"] == 4
    assert results["kafka_queue_payload_peak_bytes"] == 4 * len(SAMPLE.payload)
    assert results["flush_seconds"] == 2
    assert results["callback_latency_mean_ms"] == 21


def test_full_buffer_polls_and_retries_original_bytes() -> None:
    client = FakeClient()
    client.full_attempts = 2
    output = adapter(client)
    output.send(SAMPLE, 1)
    assert client.polls == [0.1, 0.1]
    assert client.attempts == [("sensor-events", b"motor-001", SAMPLE.payload)] * 3
    assert all(value is SAMPLE.payload for _, _, value in client.attempts)
    assert (output.enqueued, output.backpressure) == (1, 1)


def test_full_buffer_has_a_deadline() -> None:
    client = FakeClient()
    client.full_attempts = 100
    output = adapter(client)
    with pytest.raises(TimeoutError):
        output.send(SAMPLE, 0.25)
    assert sum(client.polls) == 0.25
    assert len(client.attempts) == 3
    assert not output.accepting
    output.finish()
    assert output.outcome(1, 0.25)["unsent_total"] == 1


def test_poll_runs_between_sparse_records_and_while_draining() -> None:
    config = Config.from_env({"EVENTS_PER_SECOND": "0.25", "LATE_EVENT_PROBABILITY": "0"}, DEMO_START, virtual=True)
    plans = generate(config)
    delayed = replace(next(plans), delay_ms=6000)
    immediate = next(plans)
    poll_at = []

    class StepClock(VirtualClock):
        def wait_ns(self, duration_ns: int) -> None:
            super().wait_ns(min(duration_ns, SECOND // 10))

    class ImmediateClient(FakeClient):
        def poll(self, timeout: float) -> int:
            poll_at.append(clock.now_ns())
            if self.callbacks:
                self.deliver()
            return super().poll(timeout)

    clock = StepClock(DEMO_START)
    output = adapter(ImmediateClient())
    run(config, iter([delayed, immediate]), clock, output, lambda: False, Mock(), limit=2)
    assert all(time in poll_at for time in (SECOND, 3 * SECOND, 5 * SECOND, 6 * SECOND))
    assert output.acknowledged == 2


def test_kafka_cli_fails_incomplete_run_and_discards_demo_mode(monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    client = FakeClient()
    monkeypatch.setattr("producer.kafka_output.Producer", lambda _: client)
    monkeypatch.setenv("LATE_EVENT_PROBABILITY", "0")
    monkeypatch.setattr(sys, "argv", ["producer", "--sink", "kafka", "--count", "1"])
    assert cli.main() == 1
    assert '"unknown_total":1' in capsys.readouterr().err
    monkeypatch.setattr(sys, "argv", ["producer", "--sink", "kafka", "--virtual-time", "--count", "1"])
    with pytest.raises(SystemExit) as failure:
        cli.main()
    assert failure.value.code == 2


def test_default_cli_still_writes_deterministic_jsonl(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    files = [tmp_path / "first.jsonl", tmp_path / "second.jsonl"]
    for path in files:
        monkeypatch.setattr(sys, "argv", ["producer", "--virtual-time", "--count", "2", "--output", str(path)])
        assert cli.main() == 0
    assert files[0].read_bytes() == files[1].read_bytes()
    assert len(files[0].read_bytes().splitlines()) == 2
