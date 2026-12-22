"""Collect a bounded sample of raw simulator telemetry and its Kafka metadata via PyFlink."""

import argparse
from base64 import b64encode
from datetime import UTC, datetime, timedelta
import json
import re

from pyflink.datastream import StreamExecutionEnvironment
from pyflink.table import DataTypes, Schema, StreamTableEnvironment, TableDescriptor


def collect(group: str, start: str, end: str) -> None:
    env = StreamExecutionEnvironment.get_execution_environment()
    tables = StreamTableEnvironment.create(env)
    tables.get_config().get_configuration().set_string("pipeline.name", group)
    tables.get_config().get_configuration().set_string("table.local-time-zone", "UTC")
    schema = (
        Schema.new_builder()
        .column("raw_key", DataTypes.BYTES())
        .column("raw_value", DataTypes.BYTES())
        .column_by_metadata("topic", DataTypes.STRING(), "topic", True)
        .column_by_metadata("partition_id", DataTypes.INT(), "partition", True)
        .column_by_metadata("record_offset", DataTypes.BIGINT(), "offset", True)
        .column_by_metadata("kafka_timestamp", DataTypes.TIMESTAMP_LTZ(3), "timestamp", True)
        .build()
    )
    tables.create_temporary_table(
        "smoke_input",
        TableDescriptor.for_connector("kafka").schema(schema)
        .option("topic", "sensor-events")
        .option("properties.bootstrap.servers", "kafka:9092")
        .option("properties.group.id", group)
        .option("properties.enable.auto.commit", "false")
        .option("properties.allow.auto.create.topics", "false")
        .option("scan.startup.mode", "specific-offsets")
        .option("scan.startup.specific-offsets", start)
        .option("scan.bounded.mode", "specific-offsets")
        .option("scan.bounded.specific-offsets", end)
        .option("key.format", "raw")
        .option("key.fields", "raw_key")
        .option("value.format", "raw")
        .option("value.fields-include", "EXCEPT_KEY")
        .build(),
    )
    # Collect cannot pickle the JVM Instant used by TIMESTAMP_LTZ in Flink 1.20.
    result = tables.sql_query(
        "SELECT raw_key, raw_value, topic, partition_id, record_offset, "
        "CAST(kafka_timestamp AS STRING) FROM smoke_input"
    ).execute()
    print(json.dumps({"check": "raw-kafka-job", "job_id": str(result.get_job_client().get_job_id())}), flush=True)
    with result.collect() as rows:
        for key, value, topic, partition, offset, timestamp_text in rows:
            timestamp = datetime.fromisoformat(timestamp_text)
            if timestamp.tzinfo is None:
                timestamp = timestamp.replace(tzinfo=UTC)
            timestamp_ms = (timestamp - datetime(1970, 1, 1, tzinfo=UTC)) // timedelta(milliseconds=1)
            print(json.dumps({
                "check": "raw-kafka-record", "topic": topic, "partition": partition, "offset": offset,
                "timestamp_ms": timestamp_ms, "key_base64": b64encode(key).decode("ascii"),
                "value_base64": b64encode(value).decode("ascii"),
            }), flush=True)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("group")
    parser.add_argument("start")
    parser.add_argument("end")
    args = parser.parse_args()
    if not re.fullmatch(r"stage4-raw-[a-f0-9]{32}", args.group):
        parser.error("Expected an isolated Stage 4 group")
    collect(args.group, args.start, args.end)


if __name__ == "__main__":
    main()
