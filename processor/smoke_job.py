import argparse
import json
import os
import re
import sys

from pyflink.common import Types
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.functions import MapFunction
from pyflink.java_gateway import get_gateway
from pyflink.table import DataTypes, Schema, StreamTableEnvironment, TableDescriptor


class DoubleInWorker(MapFunction):
    def map(self, value: int) -> int:
        if sys.version_info[:3] != (3, 11, 18):
            raise RuntimeError(f"Unexpected Python worker version: {sys.version}")
        return value * 2


def check_classpath() -> None:
    jvm = get_gateway().jvm
    loader = jvm.java.lang.Thread.currentThread().getContextClassLoader()
    expected = {
        "org.apache.flink.connector.kafka.source.KafkaSource": "flink-sql-connector-kafka-3.4.0-1.20.jar",
        "org.apache.flink.connector.jdbc.JdbcSink": "flink-connector-jdbc-3.4.0-1.20.jar",
        "org.postgresql.Driver": "postgresql-42.7.15.jar",
    }
    for name, jar in expected.items():
        resources = jvm.java.util.Collections.list(loader.getResources(name.replace(".", "/") + ".class"))
        loaded = jvm.java.lang.Class.forName(name, True, loader)
        location = str(loaded.getProtectionDomain().getCodeSource().getLocation())
        if resources.size() != 1 or not location.endswith(f"/lib/{jar}"):
            raise RuntimeError(f"Unexpected classpath for {name}: {location}, {resources}")
        print(json.dumps({"check": "classloading", "class": name, "jar": jar}), flush=True)


def check_worker(env: StreamExecutionEnvironment, run_id: str) -> None:
    stream = env.from_collection([1, 2, 3], type_info=Types.INT())
    mapped = stream.map(DoubleInWorker(), output_type=Types.INT()).name("double-in-python")
    with mapped.execute_and_collect(f"stage2-python-{run_id}") as results:
        actual = sorted(results)
    if actual != [2, 4, 6]:
        raise RuntimeError(f"Unexpected worker output: {actual}")
    print(json.dumps({"check": "python-worker", "result": actual}), flush=True)


def check_connectors(env: StreamExecutionEnvironment, topic: str, table: str) -> None:
    tables = StreamTableEnvironment.create(env)
    tables.get_config().get_configuration().set_string("pipeline.name", f"stage2-connectors-{topic[7:]}")
    schema = Schema.new_builder().column("payload", DataTypes.STRING()).build()
    tables.create_temporary_table(
        "smoke_input",
        TableDescriptor.for_connector("kafka")
        .schema(schema)
        .option("topic", topic)
        .option("properties.bootstrap.servers", "kafka:9092")
        .option("scan.startup.mode", "earliest-offset")
        .option("scan.bounded.mode", "latest-offset")
        .format("raw")
        .build(),
    )
    tables.create_temporary_table(
        "smoke_output",
        TableDescriptor.for_connector("jdbc")
        .schema(schema)
        .option("url", f"jdbc:postgresql://postgres:5432/{os.environ['POSTGRES_DB']}")
        .option("table-name", table)
        .option("username", os.environ["POSTGRES_USER"])
        .option("password", os.environ["POSTGRES_PASSWORD"])
        .option("sink.parallelism", "1")
        .build(),
    )
    result = tables.from_path("smoke_input").execute_insert("smoke_output")
    result.wait()
    print(json.dumps({"check": "kafka-to-jdbc", "job_id": str(result.get_job_client().get_job_id())}), flush=True)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("topic")
    parser.add_argument("table")
    args = parser.parse_args()
    for name in (args.topic, args.table):
        if not re.fullmatch(r"stage2_[a-f0-9]{32}", name):
            parser.error("Expected an isolated Stage 2 smoke object name")

    check_classpath()
    env = StreamExecutionEnvironment.get_execution_environment()
    check_worker(env, args.topic[7:])
    check_connectors(StreamExecutionEnvironment.get_execution_environment(), args.topic, args.table)


if __name__ == "__main__":
    main()
