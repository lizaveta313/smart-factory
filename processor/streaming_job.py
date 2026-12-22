"""Run the Smart Factory Kafka and keyed telemetry pipeline."""

import argparse
import json
import os
import sys

from processor.config import JOB_NAME, TEST_GROUP, JobConfig, OffsetRange
from processor.jdbc_config import JdbcConfig
from processor.validation import EventValidator


def run_job(
    config: JobConfig, bounds: OffsetRange | None, validation_only: bool, trace_valid: bool, trace_results: bool,
    jdbc: JdbcConfig | None,
) -> None:
    from pyflink.common import Configuration, Types
    from pyflink.datastream import StreamExecutionEnvironment
    from pyflink.table import StreamTableEnvironment

    from processor.diagnostics import attach_analytics_diagnostics, attach_valid_sink
    from processor.kafka_io import raw_source, rejected_sink
    from processor.keyed_processing import LATEST_TYPE, OPERATOR_NAME, OPERATOR_UID, ProcessTelemetry
    from processor.operators import REJECTED, VALIDATED_TYPE, ValidateRecords, with_event_time

    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(config.parallelism)
    env.set_max_parallelism(config.max_parallelism)
    job_config = Configuration()
    for key, value in config.recovery.job_options().items():
        job_config.set_string(key, value)
    if not validation_only:
        # Flink 1.20 can return expired MapState entries from the Beam read cache (FLINK-34625).
        job_config.set_integer("python.state.cache-size", 0)
    env.configure(job_config)
    env.get_config().set_auto_watermark_interval(config.watermark_interval_ms)
    tables = StreamTableEnvironment.create(env)
    tables.get_config().get_configuration().set_string("table.local-time-zone", "UTC")
    raw = raw_source(tables, config, bounds)
    validated = (raw.process(ValidateRecords(config.device_count), output_type=VALIDATED_TYPE)
                 .name("validate-records").uid("stage5a-validation-v1").disable_chaining())
    events = with_event_time(validated, config)
    rejected = validated.get_side_output(REJECTED)
    if validation_only:
        attach_valid_sink(events, trace_valid)
    else:
        latest = (events.key_by(lambda event: event[2], key_type=Types.STRING())
                  .process(ProcessTelemetry(config.dedup_ttl_ms, trace_results), output_type=LATEST_TYPE)
                  .name(OPERATOR_NAME).uid(OPERATOR_UID).disable_chaining())
        rejected = rejected.union(latest.get_side_output(REJECTED))
        attach_analytics_diagnostics(latest, trace_results, jdbc is not None)
        if jdbc is not None:
            from processor.jdbc_sinks import attach_jdbc_sinks

            attach_jdbc_sinks(latest, jdbc)
    rejected.sink_to(rejected_sink(config)).name("rejected-kafka-sink").uid("stage5a-rejected-kafka-v1")
    print(json.dumps({
        "kind": "streaming_job_submit", "job_name": JOB_NAME, "group": config.group,
        "parallelism": config.parallelism, "bounded": bounds is not None, "validation_only": validation_only,
        "trace_valid": trace_valid, "trace_results": trace_results, "dedup_ttl_ms": config.dedup_ttl_ms,
        "analytics_sink": "postgres" if jdbc else "technical",
    }), flush=True)
    env.execute(JOB_NAME)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--offset-range", nargs=2, metavar=("START", "END"), help="Bounded Kafka offset range")
    parser.add_argument("--validation-only", action="store_true", help="Run the Stage 5A graph in isolation")
    parser.add_argument("--trace-valid", action="store_true", help="Print valid records on TaskManager in isolated tests")
    parser.add_argument("--trace-results", action="store_true", help="Trace Stage 5B output and outcomes in isolated tests")
    parser.add_argument("--technical-sinks", action="store_true", help="Use technical sinks in isolated Stage 5 tests")
    args = parser.parse_args()
    try:
        config = JobConfig.from_env(os.environ)
        validation_only = args.validation_only or args.trace_valid
        diagnostic = args.offset_range or validation_only or args.trace_results or args.technical_sinks
        if diagnostic and not TEST_GROUP.fullmatch(config.group):
            raise ValueError("Diagnostics require an isolated stage5a/b/c or stage6 test group")
        if validation_only and args.trace_results:
            raise ValueError("Stage 5B result tracing requires the keyed processing graph")
        if args.technical_sinks and not config.group.startswith("stage5"):
            raise ValueError("Technical sinks require an isolated Stage 5 group")
        bounds = OffsetRange.parse(*args.offset_range) if args.offset_range else None
        EventValidator(config.device_count)
        jdbc = None
        technical = validation_only or args.technical_sinks or (args.trace_results and config.group.startswith("stage5"))
        if not technical:
            from database.schema import check_ready

            jdbc = JdbcConfig.from_env(os.environ)
            check_ready(jdbc.postgres, config.device_count)
    except (ValueError, KeyError, TypeError, OSError) as error:
        print(json.dumps({"kind": "streaming_job_config_error", "message": str(error)}), file=sys.stderr)
        raise SystemExit(2) from error
    run_job(config, bounds, validation_only, args.trace_valid, args.trace_results, jdbc)


if __name__ == "__main__":
    main()
