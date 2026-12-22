"""Manage the Smart Factory job on the Compose Flink cluster."""

import argparse
import fcntl
import json
import os
from pathlib import Path
import re
import subprocess
import sys
from urllib.error import HTTPError, URLError

from processor.config import JOB_NAME, TEST_GROUP, JobConfig, RecoveryConfig, snapshot_path
from processor.control import FlinkRest

APP = "/opt/factory/processor/streaming_job.py"


def snapshot_metadata(value: str) -> Path:
    path = snapshot_path(value)
    metadata = path if path.name == "_metadata" else snapshot_path(str(path / "_metadata"))
    if not metadata.is_file() or metadata.stat().st_size == 0 or not os.access(metadata, os.R_OK):
        raise ValueError(f"Missing, empty or unreadable snapshot metadata: {metadata}")
    return metadata


def preflight(api: FlinkRest, config: JobConfig) -> None:
    overview = api.request("overview")
    if overview["flink-version"] != "1.20.6" or overview["taskmanagers"] < 1:
        raise ValueError("Flink 1.20.6 JobManager and at least one TaskManager must be ready")
    if any(job["name"] == JOB_NAME for job in api.active()):
        raise ValueError(f"An active job named {JOB_NAME} already exists")
    if overview["slots-available"] < config.parallelism:
        raise ValueError(f"Flink needs at least {config.parallelism} available slots")


def submit_job(
    api: FlinkRest, config: JobConfig, snapshot: str | None, trace_results: bool = False,
    technical_sinks: bool = False,
) -> str:
    isolated = TEST_GROUP.fullmatch(config.group)
    if trace_results and not (isolated and config.group.startswith(("stage5c-", "stage6-"))):
        raise ValueError("Recovery tracing requires an isolated Stage 5C or Stage 6 test group")
    if technical_sinks and not (isolated and config.group.startswith("stage5")):
        raise ValueError("Technical sinks require an isolated Stage 5 test group")
    if isolated and config.group.startswith("stage5") and not (trace_results or technical_sinks):
        raise ValueError("Production submission requires a stable group")
    if (config.input_topic, config.rejected_topic) != ("sensor-events", "sensor-events-rejected"):
        raise ValueError("Compose submission uses the topics verified by kafka-init")
    metadata = snapshot_metadata(snapshot) if snapshot is not None else None
    with Path("/tmp/smart-factory-streaming.lock").open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as error:
            raise ValueError("A Smart Factory submission is already in progress") from error
        preflight(api, config)
        command = ["flink", "run", "-d", "-m", "jobmanager:8081"]
        if metadata is not None:
            command += ["-s", metadata.as_uri(), "--claimMode", "no_claim"]
        command += ["-py", APP]
        if trace_results:
            command.append("--trace-results")
        if technical_sinks:
            command.append("--technical-sinks")
        env = os.environ | {"FLINK_PARALLELISM": str(config.parallelism)}
        result = subprocess.run(command, env=env, timeout=90, capture_output=True, text=True, check=False)
        match = re.search(r"Job has been submitted with JobID ([a-f0-9]{32})", result.stdout)
        if result.returncode or match is None:
            detail = f"{result.stdout}\n{result.stderr}"
            for variable in ("POSTGRES_PASSWORD", "POSTGRES_WRITER_PASSWORD"):
                if secret := env.get(variable):
                    detail = detail.replace(secret, "<redacted>")
            raise ValueError(f"Flink submission failed:\n{detail}")
        job_id = match[1]
        api.wait_state(job_id, "RUNNING")
        if metadata is not None:
            restored = api.checkpoints(job_id)["latest"].get("restored")
            path = restored and restored.get("external_path")
            if not path or snapshot_metadata(path) != metadata:
                raise ValueError(f"Job {job_id} did not confirm restoration from {metadata}: {restored}")
        return job_id


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="action", required=True)
    for action in ("fresh", "restore"):
        command = commands.add_parser(action)
        command.add_argument("--parallelism", type=int)
        command.add_argument("--trace-results", action="store_true", help=argparse.SUPPRESS)
        command.add_argument("--technical-sinks", action="store_true", help="Use technical sinks in an isolated Stage 5 test")
        if action == "restore":
            command.add_argument("snapshot")
    commands.add_parser("list")
    for action in ("status", "checkpoints", "savepoint", "stop", "cancel"):
        command = commands.add_parser(action)
        command.add_argument("job_id", nargs=None if action in {"stop", "cancel"} else "?")
    args = parser.parse_args()
    api = FlinkRest()
    try:
        if args.action in {"fresh", "restore"}:
            env = dict(os.environ)
            if args.parallelism is not None:
                env["FLINK_PARALLELISM"] = str(args.parallelism)
            config = JobConfig.from_env(env)
            job_id = submit_job(api, config, getattr(args, "snapshot", None), args.trace_results, args.technical_sinks)
            print(f"Job has been submitted with JobID {job_id}")
            output = {"job_id": job_id, "state": "RUNNING", "mode": args.action}
        elif args.action == "list":
            output = api.active()
        else:
            job_id = api.select(args.job_id)
            if args.action == "status":
                output = api.status(job_id)
            elif args.action == "checkpoints":
                output = {"job_id": job_id, **api.checkpoints(job_id)}
            elif args.action == "cancel":
                api.cancel(job_id)
                output = {"job_id": job_id, "state": "CANCELED"}
            else:
                config = RecoveryConfig.from_env(os.environ)
                path = api.savepoint(job_id, config.savepoints.as_uri(), stop=args.action == "stop")
                snapshot_metadata(path)
                output = {"job_id": job_id, "path": path, "state": api.job(job_id)["state"]}
        print(json.dumps(output))
        return 0
    except (URLError, OSError, ValueError, KeyError, subprocess.TimeoutExpired) as error:
        detail = error.read().decode(errors="replace") if isinstance(error, HTTPError) else str(error)
        print(json.dumps({"kind": "flink_control_error", "action": args.action, "message": detail}), file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
