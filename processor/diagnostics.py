"""Technical sinks and isolated integration-test traces."""

from base64 import b64encode
from collections.abc import Iterator
from datetime import timedelta
from functools import partial
import json

from pyflink.common import Row, Types
from pyflink.datastream import DataStream
from pyflink.datastream.connectors.base import Sink
from pyflink.datastream.functions import ProcessFunction
from pyflink.java_gateway import get_gateway

from processor.analytics import STAT_FIELDS
from processor.keyed_processing import (
    ANOMALIES, ANOMALY_FIELDS, CountTimerResults, LATEST_FIELDS, OUTCOMES, SLIDING,
    TIMER_FIELDS, TIMER_RESULTS, TIMER_TYPE, TUMBLING, WINDOW_FIELDS,
)
from processor.models import EPOCH


def encode(data: bytes | None) -> str | None:
    return b64encode(data).decode("ascii") if data is not None else None


class TraceValidRecords(ProcessFunction):
    def process_element(self, value: Row, ctx: ProcessFunction.Context) -> Iterator[str]:
        version, event_id, device_id, device_type, event_time, published_at, readings, source = value
        topic, partition, offset, kafka_timestamp, key, payload = source
        yield json.dumps({
            "schema_version": version, "event_id": event_id, "device_id": device_id, "device_type": device_type,
            "event_time_ms": event_time, "published_at_ms": published_at, "readings_milli": readings,
            "assigned_timestamp_ms": ctx.timestamp(), "topic": topic, "partition": partition, "offset": offset,
            "kafka_timestamp_ms": kafka_timestamp, "key_base64": encode(key), "value_base64": encode(payload),
        }, separators=(",", ":"))


def attach_valid_sink(events: DataStream, trace: bool) -> None:
    if trace:
        # Observe the minimum across all active inputs after an all-to-all exchange.
        observed = (events.rebalance().process(TraceValidRecords(), output_type=Types.STRING())
                    .name("valid-probe").uid("stage5a-valid-probe-v1").disable_chaining())
        observed.print("stage5a-valid").name("valid-trace-sink").uid("stage5a-valid-trace-v1")
    else:
        attach_discard(events, "valid", "stage5a")


def attach_discard(stream: DataStream, name: str, stage: str) -> None:
    jvm = get_gateway().jvm
    discard = Sink(jvm.org.apache.flink.streaming.api.functions.sink.v2.DiscardingSink())
    stream.sink_to(discard).name(f"{name}-discard-sink").uid(f"{stage}-{name}-discard-v1")


def utc_stamp(epoch_ms: int) -> str:
    stamp = timedelta(milliseconds=epoch_ms)
    if epoch_ms < -62135596800000:
        # A sliding window for an early year 0001 event can start in year 0000.
        shifted = (EPOCH + (stamp + timedelta(days=146097))).isoformat(timespec="milliseconds")
        return "0000" + shifted[4:].replace("+00:00", "Z")
    return (EPOCH + stamp).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def trace_row(value: Row, fields: list[str], timestamps: tuple[str, ...]) -> str:
    result = dict(zip(fields, value, strict=True))
    for field in timestamps:
        result[field] = utc_stamp(result[field])
    if "stats" in result:
        result["stats"] = {name: dict(zip(STAT_FIELDS, stats, strict=True)) for name, stats in result["stats"].items()}
    return json.dumps(result, separators=(",", ":"), sort_keys=True)


def attach_trace(stream: DataStream, name: str) -> None:
    stream.print(f"stage5b-{name}").name(f"{name}-trace-sink").uid(f"stage5b-{name}-trace-v1")


def attach_analytics_diagnostics(latest: DataStream, trace: bool, jdbc: bool) -> None:
    timer_results = (latest.get_side_output(TIMER_RESULTS).map(CountTimerResults(), output_type=TIMER_TYPE)
                     .name("window-metrics").uid("stage5b-window-metrics-v1").disable_chaining())
    streams = (
        ("latest", latest, LATEST_FIELDS, ("event_time", "published_at")),
        ("tumbling", latest.get_side_output(TUMBLING), WINDOW_FIELDS, ("window_start", "window_end")),
        ("sliding", latest.get_side_output(SLIDING), WINDOW_FIELDS, ("window_start", "window_end")),
        ("anomaly", latest.get_side_output(ANOMALIES), ANOMALY_FIELDS, ("event_time", "detected_at")),
        ("timer", timer_results, TIMER_FIELDS, ()),
    )
    for name, stream, fields, timestamps in streams:
        if trace:
            encoded = (stream.map(partial(trace_row, fields=fields, timestamps=timestamps), output_type=Types.STRING())
                       .name(f"encode-{name}-trace").uid(f"stage5b-{name}-encode-v1"))
            attach_trace(encoded, name)
        elif not jdbc or name == "timer":
            attach_discard(stream, name, "stage5b")
    if trace:
        attach_trace(latest.get_side_output(OUTCOMES), "outcome")
