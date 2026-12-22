"""JDBC sinks for the three PostgreSQL analytical tables."""

from pyflink.common import Row, Types
from pyflink.common.typeinfo import RowTypeInfo
from pyflink.datastream import DataStream
from pyflink.datastream.connectors.jdbc import JdbcConnectionOptions, JdbcExecutionOptions, JdbcSink
from pyflink.java_gateway import get_gateway
from pyflink.util.java_utils import to_jarray

from processor.jdbc_config import JdbcConfig
from processor.jdbc_records import anomaly_parameters, latest_parameters, window_parameters
from processor.jdbc_statements import ANOMALY_SQL, LATEST_SQL, WINDOW_SQL
from processor.keyed_processing import ANOMALIES, SLIDING, TUMBLING

def jdbc_sink(
    statement: str, record_type: RowTypeInfo, connection: JdbcConnectionOptions, execution: JdbcExecutionOptions,
) -> JdbcSink:
    # PyFlink 1.20.6 looks for this factory on JdbcOutputFormat.
    # The pinned 3.4.0-1.20 connector supplies it on RowJdbcOutputFormat.
    gateway = get_gateway()
    jvm = gateway.jvm
    connector = jvm.org.apache.flink.connector.jdbc
    sql_types = to_jarray(jvm.int, [
        connector.utils.JdbcTypeUtil.typeInformationToSqlType(field.get_java_type_info())
        for field in record_type.get_field_types()
    ])
    loader = jvm.java.lang.Thread.currentThread().getContextClassLoader()
    output_format = loader.loadClass("org.apache.flink.connector.jdbc.internal.RowJdbcOutputFormat")
    factory = output_format.getDeclaredMethod(
        "createRowJdbcStatementBuilder", to_jarray(jvm.Class, [sql_types.getClass()]),
    )
    factory.setAccessible(True)
    builder = factory.invoke(None, to_jarray(jvm.Object, [sql_types]))
    return JdbcSink(connector.JdbcSink.sink(
        statement, builder, execution._j_jdbc_execution_options, connection._j_jdbc_connection_options,
    ))


def attach_jdbc_sinks(latest: DataStream, config: JdbcConfig) -> None:
    connection = (JdbcConnectionOptions.JdbcConnectionOptionsBuilder()
                  .with_url(config.url).with_driver_name("org.postgresql.Driver")
                  .with_user_name(config.postgres.user).with_password(config.postgres.password).build())
    execution = (JdbcExecutionOptions.builder().with_batch_size(config.batch_size)
                 .with_batch_interval_ms(config.batch_interval_ms).with_max_retries(config.max_retries).build())
    outputs = (
        ("latest", latest, latest_parameters,
         Types.ROW([Types.STRING(), Types.STRING(), Types.LONG(), Types.LONG(), Types.STRING(), Types.BOOLEAN()]),
         LATEST_SQL),
        ("windows", latest.get_side_output(TUMBLING).union(latest.get_side_output(SLIDING)), window_parameters,
         Types.ROW([Types.STRING(), Types.STRING(), Types.LONG(), Types.LONG(), Types.LONG(), Types.STRING()]),
         WINDOW_SQL),
        ("anomalies", latest.get_side_output(ANOMALIES), anomaly_parameters,
         Types.ROW([Types.STRING(), Types.STRING(), Types.STRING(), Types.LONG(), Types.DOUBLE(), Types.DOUBLE(),
                    Types.STRING(), Types.INT(), Types.LONG()]),
         ANOMALY_SQL),
    )
    for name, stream, convert, type_info, statement in outputs:
        mapped = (stream.map(lambda row, convert=convert: Row(*convert(row)), output_type=type_info)
                  .name(f"{name}-jdbc-record").uid(f"stage6-{name}-record-v1"))
        (mapped.add_sink(jdbc_sink(statement, type_info, connection, execution))
         .name(f"{name}-postgres-sink").uid(f"stage6-{name}-postgres-v1"))
