"""Prepare the Smart Factory database or run its retention policy."""

import argparse
from datetime import datetime
import json
import os
import sys
import time

from psycopg import Error

from database.config import PostgresConfig, RetentionConfig, reader_config
from database.retention import cleanup
from database.schema import check_ready, database_error, initialize
from processor.config import integer


def log(kind: str, *, error: bool = False, **details: object) -> None:
    print(json.dumps({"kind": kind, **details}), file=sys.stderr if error else sys.stdout, flush=True)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("init", "check", "cleanup", "retention"))
    parser.add_argument("--as-of", type=datetime.fromisoformat, help="Override the cleanup clock with a UTC timestamp")
    args = parser.parse_args()
    if args.as_of is not None and args.action != "cleanup":
        parser.error("--as-of is only supported for one-shot cleanup")
    try:
        if args.action in {"init", "check"}:
            count = integer(os.environ, "DEVICE_COUNT", 20, 1)
            writer = PostgresConfig.from_env(os.environ, writer=True)
            if args.action == "init":
                applied = initialize(PostgresConfig.from_env(os.environ), count, writer.user,
                                     reader=reader_config(os.environ))
                check_ready(writer, count)
                log("postgres_init", applied=applied, configured_devices=count)
            else:
                check_ready(writer, count)
                log("postgres_ready", configured_devices=count)
            return 0
        database = PostgresConfig.from_env(os.environ)
        retention = RetentionConfig.from_env(os.environ)
        while True:
            start = time.monotonic()
            try:
                result = cleanup(database, retention, args.as_of)
            except Error as error:
                if args.action == "cleanup":
                    raise
                log("postgres_cleanup_failed", error=True, message=database_error(error),
                    duration_seconds=round(time.monotonic() - start, 3))
            else:
                log("postgres_cleanup", duration_seconds=round(time.monotonic() - start, 3), **result)
            if args.action == "cleanup":
                return 0
            time.sleep(max(0, retention.interval_seconds - (time.monotonic() - start)))
    except (Error, OSError, ValueError) as error:
        log("postgres_command_failed", error=True, action=args.action,
            message=database_error(error) if isinstance(error, Error) else str(error))
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
