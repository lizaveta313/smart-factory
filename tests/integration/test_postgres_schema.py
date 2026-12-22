"""Exercise migrations, locking, types and retention against an isolated PostgreSQL 16."""

from concurrent.futures import ThreadPoolExecutor
from itertools import count
import json
import os
from pathlib import Path
import re
import subprocess

import pytest

from database.retention import RETENTION_LOCK
from database.schema import equipment_rows
from processor.jdbc_statements import LATEST_SQL
from .flink_support import poll
from .postgres_support import db_command, psql, rows, scalar, stage6_stack

pytestmark = [pytest.mark.docker, pytest.mark.skipif(
    os.getenv("RUN_POSTGRES_DOCKER_TESTS") != "1", reason="set RUN_POSTGRES_DOCKER_TESTS=1",
)]

REJECT_MIGRATION = """
import os
from pathlib import Path
from shutil import copytree
from tempfile import TemporaryDirectory
from database.config import PostgresConfig
from database.schema import MIGRATIONS, initialize
with TemporaryDirectory() as root:
    directory = Path(root) / 'migrations'
    copytree(MIGRATIONS, directory)
    if os.environ.get('CHANGE_APPLIED'):
        file = directory / '0001_analytics.sql'
        file.write_text(file.read_text() + '-- Changed')
    else:
        (directory / '0003_broken.sql').write_text('CREATE TABLE rollback_probe (id int); SELECT unknown_column;')
    initialize(PostgresConfig.from_env(os.environ), 20, directory=directory)
"""


def test_migrations_catalog_and_constraints(tmp_path: Path) -> None:
    with stage6_stack(tmp_path, DEVICE_COUNT="20") as test:
        stack = test.stack
        meta = scalar(stack, "SHOW server_version_num")
        assert meta == "160016"
        blocked = test.cli("fresh", check=False)
        assert blocked["code"] and "PostgreSQL preflight failed" in blocked["stderr"] and test.api.active() == []

        with ThreadPoolExecutor(max_workers=2) as pool:
            applied = [json.loads(r.stdout)["applied"] for r in pool.map(db_command, [stack, stack])]
        assert sorted(applied) == [[], ["0001_analytics.sql", "0002_window_conflicts.sql"]]
        saved = rows(stack, "SELECT * FROM equipment ORDER BY device_id")
        assert [(d["device_id"], d["device_type"], d["display_name"], d["profile_version"]) for d in saved] == (
            sorted(equipment_rows(20))
        )
        assert json.loads(db_command(stack).stdout)["applied"] == []
        for mismatch in (False, True):
            changed = stack.run("exec", "-T", "-e", f"CHANGE_APPLIED={'yes' if mismatch else ''}", "jobmanager",
                                "python", "-c", REJECT_MIGRATION, check=False)
            assert changed.returncode and ("Checksum" if mismatch else "0003_broken.sql failed") in changed.stderr
        assert scalar(stack, "SELECT count(*) FROM factory_schema_migrations") == "2"
        assert scalar(stack, "SELECT to_regclass('rollback_probe') IS NULL") == "t"

        stack.run("--profile", "persistence", "run", "--rm", "--no-deps", "-T", "-e", "DEVICE_COUNT=27", "database-init")
        after = rows(stack, "SELECT * FROM equipment ORDER BY device_id")
        assert len(after) == 27 and all(row in after for row in saved)
        db_command(stack)
        assert rows(stack, "SELECT * FROM equipment ORDER BY device_id") == after
        psql(stack, "UPDATE equipment SET device_type='compressor' WHERE device_id='motor-001'")
        failed = db_command(stack, check=False)
        assert failed.returncode and "conflict for motor-001" in failed.stderr
        psql(stack, "UPDATE equipment SET device_type='electric_motor' WHERE device_id='motor-001'")
        psql(stack, "CREATE ROLE stage6_writer")
        stack.run("exec", "-T", "jobmanager", "python", "-c", """
import os
from database.config import PostgresConfig
from database.schema import initialize
initialize(PostgresConfig.from_env(os.environ), 20, 'stage6_writer')
""")
        assert scalar(stack, """
            SELECT has_table_privilege('stage6_writer', 'equipment_latest', 'UPDATE')
                AND has_table_privilege('stage6_writer', 'anomalies', 'INSERT')
                AND NOT has_table_privilege('stage6_writer', 'equipment', 'INSERT')
                AND NOT has_table_privilege('stage6_writer', 'window_aggregates', 'UPDATE')
        """) == "t"
        indexes = count(1)
        statement = re.sub(r"\?", lambda _: f"${next(indexes)}", LATEST_SQL)
        prepared = "SET ROLE stage6_writer; PREPARE write_latest AS " + statement + "; "

        def latest_sql(ms: int) -> str:
            return prepared + f"""EXECUTE write_latest(
                'motor-001', '00000000-0000-5000-8000-000000000001', {ms}, {ms}, '{{"temperature_c":1}}', false
            )"""

        with ThreadPoolExecutor(max_workers=2) as pool:
            future_new = pool.submit(psql, stack, "BEGIN; " + latest_sql(31000) + "; SELECT pg_sleep(0.7); COMMIT")
            future_old = pool.submit(psql, stack, latest_sql(30000))
            for result in (future_new, future_old):
                result.result(timeout=15)
        saved_latest = rows(stack, "SELECT * FROM equipment_latest")
        assert len(saved_latest) == 1 and saved_latest[0]["event_time"] == "1970-01-01T00:00:31+00:00"
        psql(stack, latest_sql(31000))
        psql(stack, latest_sql(30000))
        assert rows(stack, "SELECT * FROM equipment_latest") == saved_latest
        for query, invariant in (
            ("INSERT INTO equipment VALUES ('bad','unknown','name',1,now())", "check constraint"),
            ("INSERT INTO equipment VALUES ('bad','compressor','name',0,now())", "check constraint"),
            ("INSERT INTO equipment SELECT * FROM equipment LIMIT 1", "duplicate key"),
            ("INSERT INTO equipment_latest VALUES ('missing',gen_random_uuid(),now(),now(),now(),'{}',false)", "foreign key"),
            ("INSERT INTO equipment_latest VALUES ('motor-001',gen_random_uuid(),now(),now(),now(),'[]',false)", "check constraint"),
            ("INSERT INTO window_aggregates VALUES ('motor-001','tumbling_10s',to_timestamp(1),to_timestamp(11),1,'{}')",
             "check constraint"),
            ("INSERT INTO window_aggregates VALUES ('motor-001','sliding_60s_10s',to_timestamp(0),to_timestamp(10),1,'{}')",
             "check constraint"),
            ("INSERT INTO anomalies VALUES ('motor-001',gen_random_uuid(),'x',now(),2,1,'above',1,now())",
             "check constraint"),
        ):
            result = psql(stack, query, check=False)
            assert result.returncode and invariant in result.stderr
        indexes = rows(stack, """SELECT indexname FROM pg_indexes WHERE tablename IN
            ('equipment','equipment_latest','window_aggregates','anomalies') ORDER BY indexname""")
        assert {index["indexname"] for index in indexes} == {
            "equipment_pkey", "equipment_latest_pkey", "window_aggregates_pkey", "anomalies_pkey",
            "equipment_type_id_idx", "equipment_latest_time_idx", "windows_kind_end_device_idx",
            "windows_device_kind_end_idx", "windows_end_idx", "anomalies_time_key_idx", "anomalies_device_time_idx",
        }
        stack.run("up", "-d", "--no-deps", "--force-recreate", "--wait", "--wait-timeout", "65", "postgres", timeout=75)
        assert rows(stack, "SELECT * FROM equipment ORDER BY device_id") == after
        assert rows(stack, "SELECT * FROM equipment_latest") == saved_latest
        assert json.loads(db_command(stack).stdout)["applied"] == []
        submission = subprocess.run(
            ("bash", "scripts/submit_flink.sh", "--env-file", str(stack.env_file), "-p", stack.project),
            env=os.environ | stack.settings | {"COMPOSE_PROJECT_NAME": stack.project, "FLINK_KAFKA_GROUP_ID": test.group},
            text=True, capture_output=True, timeout=160, check=False,
        )
        assert submission.returncode == 0, (submission.stdout, submission.stderr)
        active = json.loads(submission.stdout.splitlines()[-1])
        assert active["state"] == "RUNNING"
        test.jobs.append(active["job_id"])
        assert test.vertex(active["job_id"], "latest-postgres-sink")["parallelism"] == 2
        test.evidence.update(server_version_num=meta, concurrent_migrations=applied, indexes=indexes,
                             catalog_count=len(after), latest_concurrency=saved_latest, launcher=active)


def test_final_window_sql_and_retention(tmp_path: Path) -> None:
    with stage6_stack(tmp_path, POSTGRES_RETENTION_INTERVAL_SECONDS="1") as test:
        stack = test.stack
        db_command(stack)

        def call(count: int, avg: int = 1, start: int = 0) -> str:
            stats = json.dumps({"temperature_c": {"count": count, "avg": avg, "min": avg, "max": avg}})
            return (
                f"CALL persist_final_window('motor-001','tumbling_10s',to_timestamp({start}),"
                f"to_timestamp({start + 10}),{count},'{stats}'::jsonb)"
            )

        psql(stack, call(3))
        first = rows(stack, "SELECT * FROM window_aggregates")
        psql(stack, call(3))
        assert rows(stack, "SELECT * FROM window_result_conflicts") == []
        psql(stack, call(2))
        conflict = rows(stack, "SELECT * FROM window_result_conflicts")
        assert conflict[0]["incoming_event_count"] == 2
        for request in (call(3, 5), call(4), call(2)):
            psql(stack, request)
            assert rows(stack, "SELECT * FROM window_aggregates") == first
            assert rows(stack, "SELECT * FROM window_result_conflicts") == conflict

        with ThreadPoolExecutor(max_workers=2) as pool:
            races = [pool.submit(psql, stack, query) for query in (
                "BEGIN; " + call(1, start=10) + "; SELECT pg_sleep(0.7); COMMIT",
                call(7, start=10),
            )]
            for result in races:
                result.result(timeout=15)
        canonical, = rows(stack, "SELECT event_count FROM window_aggregates WHERE window_start=to_timestamp(10)")
        diagnostic, = rows(stack, "SELECT incoming_event_count FROM window_result_conflicts WHERE window_start=to_timestamp(10)")
        assert {canonical["event_count"], diagnostic["incoming_event_count"]} == {1, 7}
        test.evidence.update(concurrent_first_window=canonical, conflicting_variant=diagnostic, first_conflict=conflict[0])

        assert scalar(stack, "SELECT extract(epoch FROM factory_timestamp_ms(-62135596850000))*1000") == "-62135596850000.000000"
        assert scalar(stack, "SELECT factory_timestamp_ms(253402300799999)") == "9999-12-31 23:59:59.999+00"

        psql(stack, """
            INSERT INTO window_aggregates (device_id,window_kind,window_start,window_end,event_count,stats)
            SELECT 'pump-001','tumbling_10s','2026-01-03T00:00:00Z'::timestamptz - i*interval '10s',
                   '2026-01-03T00:00:10Z'::timestamptz - i*interval '10s',1,'{}'
            FROM generate_series(0,2004) AS i;
            INSERT INTO anomalies
            SELECT 'pump-001',md5(i::text)::uuid,'temperature_c','2025-12-11T00:00:00Z'::timestamptz - i*interval '1ms',
                   0,1,'below',1,now() FROM generate_series(-1,2003) AS i;
            INSERT INTO equipment_latest (device_id,event_id,event_time,published_at,readings,has_anomaly)
            VALUES ('pump-001',gen_random_uuid(),to_timestamp(0),to_timestamp(0),'{}',false);
            ANALYZE window_aggregates;
            ANALYZE anomalies;
        """)
        source = """
from database.retention import TABLES, delete_batch
from database.schema import connection
from database.config import PostgresConfig
import os
with connection(PostgresConfig.from_env(os.environ)) as conn:
    for (table, column, keys), cutoff in zip(TABLES, ('2026-01-03T00:00:00Z', '2025-12-11T00:00:00Z')):
        with conn.transaction(force_rollback=True):
            for line, in conn.execute('EXPLAIN (ANALYZE, BUFFERS) ' + delete_batch(table, column, keys).as_string(conn),
                                      (cutoff, 25)):
                print(line)
"""
        plan = stack.run("exec", "-T", "jobmanager", "python", "-c", source).stdout
        assert "windows_end_idx" in plan and "anomalies_time_key_idx" in plan and "Buffers:" in plan
        test.directory.mkdir(parents=True, exist_ok=True)
        (test.directory / "retention-plans.txt").write_text(plan)
        prepared_queries = Path("database/queries/api_preview.sql").read_text()
        plans = psql(stack, prepared_queries + """
            EXPLAIN (ANALYZE, BUFFERS) EXECUTE equipment_page('electric_motor', NULL, 50, now());
            EXPLAIN (ANALYZE, BUFFERS) EXECUTE equipment_by_id('pump-001');
            EXPLAIN (ANALYZE, BUFFERS) EXECUTE equipment_history(
                'pump-001','tumbling_10s','2026-01-02T23:59:00Z','2026-01-03T00:01:00Z',50);
            EXPLAIN (ANALYZE, BUFFERS) EXECUTE equipment_history(
                'pump-001','sliding_60s_10s','2026-01-02T23:59:00Z','2026-01-03T00:01:00Z',50);
            EXPLAIN (ANALYZE, BUFFERS) EXECUTE anomalies_by_period(
                '2025-12-10T23:59:59Z','2025-12-11T00:00:00Z',50);
            EXPLAIN (ANALYZE, BUFFERS) EXECUTE latest_anomalies_by_device('pump-001',50);
            EXPLAIN (ANALYZE, BUFFERS) EXECUTE overview('2025-12-10','2026-01-03',now(),NULL,'hydraulic_pump');
            EXPLAIN (ANALYZE, BUFFERS) EXECUTE latest_write_sample(now()-interval '1 minute',now());
        """).stdout
        assert plans.count("Execution Time:") == 8
        (test.directory / "api-plans.txt").write_text(plans)
        as_of = "2026-01-10T00:00:00Z"
        limited = stack.run("--profile", "persistence", "run", "--rm", "--no-deps", "-T", "-e",
                            "POSTGRES_RETENTION_MAX_BATCHES=1", "database-init", "cleanup", "--as-of", as_of)
        first_run = json.loads(limited.stdout)["tables"]
        assert {data["deleted"] for data in first_run.values()} == {1000}
        second = json.loads(db_command(stack, "cleanup", "--as-of", as_of).stdout)["tables"]
        assert second["window_aggregates"]["deleted"] == 1005 and second["anomalies"]["deleted"] == 1003
        assert scalar(stack, "SELECT count(*) FROM window_aggregates") == "2"
        assert scalar(stack, "SELECT count(*) FROM anomalies") == "2"
        assert scalar(stack, "SELECT count(*) FROM window_result_conflicts") == "0"
        assert scalar(stack, "SELECT count(*) FROM equipment_latest") == "1"
        assert scalar(stack, "SELECT count(*) FROM equipment") == "26"
        psql(stack, call(3))
        psql(stack, """
            INSERT INTO anomalies VALUES ('pump-001','00000000-0000-5000-8000-000000000002',
                'temperature_c','2025-12-10T00:00:00Z',-1,2,'below',1,now())
        """)
        replay = json.loads(db_command(stack, "cleanup", "--as-of", as_of).stdout)["tables"]
        assert {data["deleted"] for data in replay.values()} == {1}
        assert all(data["deleted"] == 0 for data in json.loads(
            db_command(stack, "cleanup", "--as-of", as_of).stdout)["tables"].values())
        with ThreadPoolExecutor(max_workers=1) as pool:
            holder = pool.submit(psql, stack, f"SELECT pg_advisory_lock({RETENTION_LOCK}); SELECT pg_sleep(8)")
            poll(lambda: scalar(stack, f"SELECT count(*) FROM pg_locks WHERE locktype='advisory' AND objid={RETENTION_LOCK}"),
                 lambda result: result == "1", "retention advisory lock")
            assert json.loads(db_command(stack, "cleanup", "--as-of", as_of).stdout)["status"] == "busy"
            holder.result(timeout=12)

        stack.run("--profile", "persistence", "up", "-d", "database-retention", timeout=65)
        psql(stack, call(3))

        def retention_logs() -> list[str]:
            return [line for line in stack.run("--profile", "persistence", "logs", "--no-color", "database-retention").stdout.splitlines()
                    if '"kind": "postgres_cleanup"' in line and '"status": "ok"' in line]

        timers = poll(retention_logs, lambda entries: len(entries) >= 2, "two scheduled retention cycles")
        poll(lambda: scalar(stack, "SELECT count(*) FROM window_aggregates WHERE window_start=to_timestamp(0)"),
             lambda result: result == "0", "expired replay removed by the scheduler")
        test.evidence.update(retention_first=first_run, retention_second=second, retention_historical_replay=replay,
                             retention_concurrent="busy", scheduled_cycles=timers[:2])
