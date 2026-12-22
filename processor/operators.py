"""PyFlink row serialization, validation, and event-time operators."""

from collections.abc import Iterator
from datetime import UTC, datetime
import json

from pyflink.common import Row, Types
from pyflink.common.time import Duration
from pyflink.common.watermark_strategy import TimestampAssigner, WatermarkStrategy
from pyflink.datastream import DataStream
from pyflink.datastream.functions import ProcessFunction, RuntimeContext
from pyflink.datastream.output_tag import OutputTag

from processor.config import JobConfig
from processor.models import RawKafkaRecord, Reason, RejectedEvent, epoch_ms
from processor.validation import EventValidator

SOURCE_TYPE = Types.ROW_NAMED(
    ["topic", "partition", "offset", "kafka_timestamp_ms", "raw_key", "raw_value"],
    [Types.STRING(), Types.INT(), Types.LONG(), Types.LONG(),
     Types.PRIMITIVE_ARRAY(Types.BYTE()), Types.PRIMITIVE_ARRAY(Types.BYTE())],
)
VALIDATED_TYPE = Types.ROW_NAMED(
    ["schema_version", "event_id", "device_id", "device_type", "event_time_ms", "published_at_ms", "readings_milli", "source"],
    [Types.INT(), Types.STRING(), Types.STRING(), Types.STRING(), Types.LONG(), Types.LONG(),
     Types.MAP(Types.STRING(), Types.LONG()), SOURCE_TYPE],
)
REJECTED = OutputTag("rejected-events", Types.STRING())


def raw_record(row: Row) -> RawKafkaRecord:
    key, value, topic, partition, offset, timestamp = row
    return RawKafkaRecord(
        topic, partition, offset, epoch_ms(datetime.fromisoformat(timestamp).replace(tzinfo=UTC)),
        bytes(key) if key is not None else None, bytes(value) if value is not None else None,
    )


class ValidateRecords(ProcessFunction):
    def __init__(self, device_count: int) -> None:
        self.device_count = device_count

    def open(self, runtime_context: RuntimeContext) -> None:
        self.validator = EventValidator(self.device_count)
        metrics = runtime_context.get_metrics_group()
        self.received = metrics.counter("received_total")
        self.valid = metrics.counter("valid_total")
        self.invalid = metrics.counter("invalid_total")
        self.by_reason = {reason: metrics.counter(f"reject_{reason}_total") for reason in Reason if reason != Reason.TOO_LATE}

    def process_element(self, value: Row, ctx: ProcessFunction.Context) -> Iterator[Row | tuple[OutputTag, str]]:
        self.received.inc()
        source = raw_record(value)
        result = self.validator.validate(source)
        if isinstance(result, RejectedEvent):
            self.invalid.inc()
            self.by_reason[result.reason].inc()
            yield REJECTED, json.dumps(result.as_message(), separators=(",", ":"))
        else:
            self.valid.inc()
            yield Row(
                result.schema_version, result.event_id, result.device_id, result.device_type,
                result.event_time_ms, result.published_at_ms, result.readings_milli,
                Row(source.topic, source.partition, source.offset, source.kafka_timestamp_ms, source.raw_key, source.raw_value),
            )


class EventTimeAssigner(TimestampAssigner):
    def extract_timestamp(self, value: Row, record_timestamp: int) -> int:
        return value[4]


def with_event_time(validated: DataStream, config: JobConfig) -> DataStream:
    strategy = (WatermarkStrategy.for_bounded_out_of_orderness(Duration.of_millis(config.out_of_order_ms))
                .with_idleness(Duration.of_millis(config.idle_ms))
                .with_timestamp_assigner(EventTimeAssigner()))
    # The returned transformation is the Python API's post-watermark unwrap map.
    return validated.assign_timestamps_and_watermarks(strategy).name("event-time").uid("stage5a-event-time-v1")
