"""Managed keyed state and event-time outputs for the telemetry job."""

from collections.abc import Iterator
import json

from pyflink.common import Row, Types
from pyflink.common.time import Time
from pyflink.datastream.functions import KeyedProcessFunction, MapFunction, RuntimeContext
from pyflink.datastream.output_tag import OutputTag
from pyflink.datastream.state import MapStateDescriptor, StateTtlConfig

from processor.analytics import (
    Accumulator, Outcome, SensorAccumulator, SLIDING_MS, STAT_FIELDS, TUMBLING_MS,
    accumulate, average_milli, base_start, classify, closing_timers, find_anomalies, merge, working_thresholds,
)
from processor.models import RawKafkaRecord, Reason, RejectedEvent
from processor.operators import REJECTED

OPERATOR_NAME = "process-telemetry"
OPERATOR_UID = "stage5b-process-telemetry-v1"
SEEN_STATE = "seen-event-ids-v1"
BASE_STATE = "base-10s-accumulators-v1"
LATE_DETAIL = "event_time is at or behind current watermark"

SENSOR_STATE_TYPE = Types.ROW_NAMED(
    ["count", "sum_milli", "min_milli", "max_milli"], [Types.LONG()] * 4,
)
BASE_TYPE = Types.ROW_NAMED(
    ["event_count", "sensors"], [Types.LONG(), Types.MAP(Types.STRING(), SENSOR_STATE_TYPE)],
)
LATEST_FIELDS = ["device_id", "event_id", "event_time", "published_at", "readings", "has_anomaly"]
LATEST_TYPE = Types.ROW_NAMED(
    LATEST_FIELDS, [Types.STRING(), Types.STRING(), Types.LONG(), Types.LONG(),
                    Types.MAP(Types.STRING(), Types.DOUBLE()), Types.BOOLEAN()],
)
STAT_TYPE = Types.ROW_NAMED(STAT_FIELDS, [Types.LONG(), Types.DOUBLE(), Types.DOUBLE(), Types.DOUBLE()])
WINDOW_FIELDS = ["device_id", "window_kind", "window_start", "window_end", "event_count", "stats"]
WINDOW_TYPE = Types.ROW_NAMED(
    WINDOW_FIELDS,
    [Types.STRING(), Types.STRING(), Types.LONG(), Types.LONG(), Types.LONG(), Types.MAP(Types.STRING(), STAT_TYPE)],
)
ANOMALY_FIELDS = [
    "device_id", "event_id", "sensor", "event_time", "value", "threshold", "direction", "profile_version", "detected_at",
]
ANOMALY_TYPE = Types.ROW_NAMED(
    ANOMALY_FIELDS, [Types.STRING(), Types.STRING(), Types.STRING(), Types.LONG(), Types.DOUBLE(),
                     Types.DOUBLE(), Types.STRING(), Types.INT(), Types.LONG()],
)
TUMBLING = OutputTag("tumbling-10s", WINDOW_TYPE)
SLIDING = OutputTag("sliding-60s-10s", WINDOW_TYPE)
ANOMALIES = OutputTag("anomalies", ANOMALY_TYPE)
OUTCOMES = OutputTag("outcome-probe", Types.STRING())
TIMER_FIELDS = ["device_id", "timer_ms", "tumbling", "sliding", "removed", "removed_start_ms"]
TIMER_TYPE = Types.ROW_NAMED(TIMER_FIELDS, [Types.STRING(), Types.LONG(), Types.BOOLEAN(), Types.BOOLEAN(),
                                          Types.BOOLEAN(), Types.LONG()])
TIMER_RESULTS = OutputTag("timer-results", TIMER_TYPE)

METRICS = (
    "accepted_total", "duplicate_total", "too_late_total", "anomaly_events_total", "anomaly_records_total",
    "latest_updates_total", "base_buckets_created_total",
)
WINDOW_METRICS = ("tumbling_windows_total", "sliding_windows_total", "base_buckets_removed_total")


class CountTimerResults(MapFunction):
    """Report timer metrics in an element callback, including on idle keyed inputs."""

    def open(self, runtime_context: RuntimeContext) -> None:
        group = runtime_context.get_metrics_group()
        self.timers = group.counter("event_time_timers_total")
        self.results = [group.counter(name) for name in WINDOW_METRICS]

    def map(self, value: Row) -> Row:
        self.timers.inc()
        for counter, emitted in zip(self.results, (value[2], value[3], value[4]), strict=True):
            if emitted:
                counter.inc()
        return value


def decode_bucket(row: Row | None) -> Accumulator | None:
    if row is None:
        return None
    return Accumulator(row[0], {name: SensorAccumulator(*stats) for name, stats in row[1].items()})


def window_row(device_id: str, kind: str, start: int, end: int, bucket: Accumulator) -> Row:
    stats = {
        name: Row(entry.count, average_milli(entry.sum_milli, entry.count) / 1000,
                  entry.min_milli / 1000, entry.max_milli / 1000)
        for name, entry in bucket.sensors.items()
    }
    return Row(device_id, kind, start, end, bucket.event_count, stats)


class ProcessTelemetry(KeyedProcessFunction):
    def __init__(self, dedup_ttl_ms: int, trace: bool = False) -> None:
        self.dedup_ttl_ms = dedup_ttl_ms
        self.trace = trace

    def open(self, runtime_context: RuntimeContext) -> None:
        self.subtask = runtime_context.get_index_of_this_subtask()
        descriptor = MapStateDescriptor(SEEN_STATE, Types.STRING(), Types.BOOLEAN())
        ttl = (StateTtlConfig.new_builder(Time.milliseconds(self.dedup_ttl_ms))
               .update_ttl_on_create_and_write().never_return_expired().use_processing_time()
               .cleanup_incrementally(5, True).build())
        descriptor.enable_time_to_live(ttl)
        self.seen = runtime_context.get_map_state(descriptor)
        self.buckets = runtime_context.get_map_state(MapStateDescriptor(BASE_STATE, Types.LONG(), BASE_TYPE))
        self.profiles = working_thresholds()
        group = runtime_context.get_metrics_group()
        self.counters = {name: group.counter(name) for name in METRICS}

    def process_element(
        self, value: Row, ctx: KeyedProcessFunction.Context,
    ) -> Iterator[Row | tuple[OutputTag, Row | str]]:
        _, event_id, device_id, device_type, event_time, published_at, readings, source = value
        timer = ctx.timer_service()
        watermark = timer.current_watermark()
        seen = self.seen.get(event_id) is not None
        outcome = classify(seen, event_time, watermark)
        if not seen:
            # The first valid sighting is recorded even if it is too late.
            self.seen.put(event_id, True)
        self.counters[f"{outcome}_total"].inc()
        if self.trace:
            yield OUTCOMES, json.dumps({
                "topic": source[0], "partition": source[1], "offset": source[2],
                "event_id": event_id, "device_id": device_id, "outcome": outcome,
                "keyed_subtask": self.subtask,
                "timestamp_ms": event_time, "watermark_ms": watermark,
                "processing_time_ms": timer.current_processing_time(),
            }, separators=(",", ":"))
        if outcome == Outcome.DUPLICATE:
            return
        if outcome == Outcome.TOO_LATE:
            topic, partition, offset, kafka_timestamp, key, payload = source
            raw = RawKafkaRecord(topic, partition, offset, kafka_timestamp, key, payload)
            rejected = RejectedEvent(raw, Reason.TOO_LATE, LATE_DETAIL, event_id, device_id)
            yield REJECTED, json.dumps(rejected.as_message(), separators=(",", ":"))
            return

        start = base_start(event_time)
        previous = decode_bucket(self.buckets.get(start))
        bucket = accumulate(previous, readings)
        self.buckets.put(start, Row(bucket.event_count, {name: Row(*stats) for name, stats in bucket.sensors.items()}))
        if previous is None:
            self.counters["base_buckets_created_total"].inc()
            for timestamp in closing_timers(start):
                timer.register_event_time_timer(timestamp)

        anomalies = find_anomalies(readings, self.profiles[device_type])
        if anomalies:
            self.counters["anomaly_events_total"].inc()
            self.counters["anomaly_records_total"].inc(len(anomalies))
            detected_at = timer.current_processing_time()
            for anomaly in anomalies:
                yield ANOMALIES, Row(
                    device_id, event_id, anomaly.sensor, event_time, anomaly.value_milli / 1000,
                    anomaly.threshold_milli / 1000, anomaly.direction, anomaly.profile_version, detected_at,
                )
        self.counters["latest_updates_total"].inc()
        yield Row(device_id, event_id, event_time, published_at,
                  {name: value / 1000 for name, value in readings.items()}, bool(anomalies))

    def on_timer(
        self, timestamp: int, ctx: KeyedProcessFunction.OnTimerContext,
    ) -> Iterator[tuple[OutputTag, Row]]:
        device_id = ctx.get_current_key()
        end = timestamp + 1
        oldest = end - SLIDING_MS
        starts = range(oldest, end, TUMBLING_MS)
        buckets = [decode_bucket(self.buckets.get(start)) for start in starts]
        latest = buckets[-1]
        if latest is not None:
            yield TUMBLING, window_row(device_id, "tumbling_10s", end - TUMBLING_MS, end, latest)
        sliding = merge(buckets)
        if sliding.event_count:
            yield SLIDING, window_row(device_id, "sliding_60s_10s", oldest, end, sliding)
        removed = buckets[0] is not None
        if removed:
            self.buckets.remove(oldest)
            if self.trace and self.buckets.get(oldest) is not None:
                raise RuntimeError("Base interval is still visible after removal")
        yield TIMER_RESULTS, Row(device_id, timestamp, latest is not None, bool(sliding.event_count), removed,
                                 oldest if removed else None)
