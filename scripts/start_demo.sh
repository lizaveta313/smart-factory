#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."
compose=(docker compose --profile kafka --profile persistence --profile apps)
snapshot=
usage() {
    echo "Usage: bash scripts/start_demo.sh [--restore SNAPSHOT_URI]"
}

if (( $# > 0 )); then
    case "$1" in
        --help|-h) usage; exit 0 ;;
        --restore)
            if (( $# == 2 )) && [[ -n "$2" ]]; then
                snapshot=$2
            else
                usage >&2
                exit 2
            fi
            ;;
        *) usage >&2; exit 2 ;;
    esac
fi

stage="checking Docker Engine and Compose configuration"
trap 'status=$?; printf "Smart Factory startup failed while %s (exit %s).\n" "$stage" "$status" >&2; exit "$status"' ERR
command -v docker >/dev/null || { echo "Docker CLI is required." >&2; exit 1; }
docker compose version
docker info --format '{{.ServerVersion}}'
"${compose[@]}" config --quiet

stage="checking the dedicated PostgreSQL reader configuration"
"${compose[@]}" config --environment | awk '
    /^POSTGRES_READER_USER=/ { reader = substr($0, index($0, "=") + 1) }
    /^POSTGRES_READER_PASSWORD=/ { password = length(substr($0, index($0, "=") + 1)) }
    /^POSTGRES_USER=/ { owner = substr($0, index($0, "=") + 1) }
    /^POSTGRES_WRITER_USER=/ { writer = substr($0, index($0, "=") + 1) }
    END {
        if (reader == "" || !password) {
            print "Set POSTGRES_READER_USER and POSTGRES_READER_PASSWORD in .env." > "/dev/stderr"
            exit 1
        }
        if (owner == "") owner = "smart_factory"
        if (reader == owner || reader == writer) {
            print "The API reader must be a separate login." > "/dev/stderr"
            exit 1
        }
    }
'

stage="starting Kafka, PostgreSQL and Flink"
"${compose[@]}" up -d --build --no-recreate --wait --wait-timeout 180 kafka postgres jobmanager taskmanager

stage="checking for an active Smart Factory job"
job_id=$("${compose[@]}" exec -T jobmanager python -c '
from processor.config import JOB_NAME
from processor.control import FlinkRest

jobs = [job for job in FlinkRest().active() if job["name"] == JOB_NAME]
if len(jobs) > 1:
    raise SystemExit("Multiple active Smart Factory jobs found. Inspect Flink before starting.")
if jobs:
    print(jobs[0]["jid"])
')
if [[ -n "$job_id" ]]; then
    if [[ -n "$snapshot" ]]; then
        printf 'Smart Factory job %s is already active. Stop it before restoring a snapshot.\n' "$job_id" >&2
        exit 1
    fi
    printf 'Using active Smart Factory job %s.\n' "$job_id"
elif [[ -n "$snapshot" ]]; then
    stage="restoring the Smart Factory job"
    bash scripts/flinkctl.sh restore "$snapshot"
else
    stage="initializing Kafka and PostgreSQL and submitting the Smart Factory job"
    bash scripts/submit_flink.sh
fi

stage="waiting for the Smart Factory job and a completed checkpoint"
"${compose[@]}" exec -T jobmanager python -c '
from processor.control import FlinkRest, wait_for

api = FlinkRest()
job_id = api.select(None)
api.wait_state(job_id, "RUNNING")
checkpoint = wait_for(lambda: api.checkpoints(job_id)["latest"].get("completed"),
                      f"a completed checkpoint for {job_id}", 90)
print("Flink job {} is RUNNING, checkpoint {} completed.".format(job_id, checkpoint["id"]))
'

stage="starting PostgreSQL retention, FastAPI and Dashboard"
"${compose[@]}" up -d --build --no-recreate --wait --wait-timeout 180 database-retention backend dashboard

stage="waiting for FastAPI readiness"
"${compose[@]}" exec -T backend python3 -c '
from time import monotonic, sleep
from urllib.error import URLError
from urllib.request import urlopen

deadline = monotonic() + 90
failure = "readiness did not return HTTP 200"
while monotonic() < deadline:
    try:
        with urlopen("http://127.0.0.1:8000/health/ready", timeout=3) as response:
            if response.status == 200:
                break
    except URLError as error:
        failure = str(error)
    sleep(1)
else:
    raise SystemExit(f"FastAPI readiness failed ({failure}). Check reader settings, database-init and the backend container configuration.")
'

stage="checking FastAPI from the Dashboard network"
"${compose[@]}" exec -T dashboard python3 -c '
import os
from urllib.error import URLError
from urllib.request import urlopen

base = os.environ["API_BASE_URL"].rstrip("/")
for path in ("/health/ready", "/api/v1/overview"):
    try:
        with urlopen(base + path, timeout=5) as response:
            if response.status != 200:
                raise SystemExit(f"Dashboard API check failed for {path}.")
    except (URLError, ValueError):
        raise SystemExit(f"Dashboard API check failed for {path}. Check API_BASE_URL and the backend.")
print("Dashboard can read FastAPI readiness and Overview.")
'

stage="starting the Kafka simulator"
"${compose[@]}" up -d --build --no-recreate --wait --wait-timeout 180 kafka-producer

stage="reading published addresses"
flink_address=$("${compose[@]}" port jobmanager 8081)
backend_address=$("${compose[@]}" port backend 8000)
dashboard_address=$("${compose[@]}" port dashboard 8501)
printf 'Flink UI    http://%s\nFastAPI     http://%s/docs\nDashboard   http://%s\n' \
    "$flink_address" "$backend_address" "$dashboard_address"
