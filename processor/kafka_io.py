"""Kafka Table source and Kafka DataStream sink for Stage 5A."""

from pyflink.common.serialization import SimpleStringSchema
from pyflink.datastream import DataStream
from pyflink.datastream.connectors.kafka import DeliveryGuarantee, KafkaRecordSerializationSchema, KafkaSink
from pyflink.table import DataTypes, Schema, StreamTableEnvironment, TableDescriptor

from processor.config import JobConfig, OffsetRange


def raw_source(tables: StreamTableEnvironment, config: JobConfig, bounds: OffsetRange | None) -> DataStream:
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
    descriptor = (
        TableDescriptor.for_connector("kafka").schema(schema)
        .option("topic", config.input_topic)
        .option("properties.bootstrap.servers", config.bootstrap)
        .option("properties.group.id", config.group)
        .option("properties.enable.auto.commit", "false")
        .option("properties.allow.auto.create.topics", "false")
        .option("key.format", "raw")
        .option("key.fields", "raw_key")
        .option("value.format", "raw")
        .option("value.fields-include", "EXCEPT_KEY")
    )
    if bounds is None:
        descriptor.option("scan.startup.mode", "earliest-offset")
    else:
        (descriptor.option("scan.startup.mode", "specific-offsets")
         .option("scan.startup.specific-offsets", bounds.table_option(bounds.start))
         .option("scan.bounded.mode", "specific-offsets")
         .option("scan.bounded.specific-offsets", bounds.table_option(bounds.end)))
    tables.create_temporary_table("factory_raw_kafka", descriptor.build())
    # Convert the JVM Instant before crossing the Table/DataStream boundary.
    raw = tables.sql_query(
        "SELECT raw_key, raw_value, topic, partition_id, record_offset, "
        "CAST(kafka_timestamp AS STRING) AS kafka_timestamp_utc FROM factory_raw_kafka"
    )
    return tables.to_data_stream(raw)


def rejected_sink(config: JobConfig) -> KafkaSink:
    serializer = (KafkaRecordSerializationSchema.builder()
                  .set_topic(config.rejected_topic)
                  .set_value_serialization_schema(SimpleStringSchema())
                  .build())
    return (KafkaSink.builder()
            .set_bootstrap_servers(config.bootstrap)
            .set_record_serializer(serializer)
            .set_delivery_guarantee(DeliveryGuarantee.AT_LEAST_ONCE)
            .set_property("acks", "all")
            .build())
