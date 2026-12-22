"""Run the frozen Stage 9C.5 series in isolated Compose projects."""

import argparse
from datetime import datetime
import hashlib
import json
import os
from pathlib import Path
import re
import signal
import subprocess
import sys
from time import sleep, time
from uuid import uuid4

from benchmarks.admission import IMAGES, runtime_images
from benchmarks.matrix_summary import evaluate, read_json
from benchmarks.model import ROOT, arguments
from benchmarks.recovery import RecoveryLive
from benchmarks.run import configuration, execute, request_stop
from benchmarks.stack import Interrupted, atomic, docker, project_lock, run_cmd, utc

OUTPUT = ROOT / ".venv/stage9-evidence/9c5"
POSITION_FILE = OUTPUT / "attempt-index.json"


def workload(plan: dict) -> list[str]:
    timing, config, retention = plan["timing_seconds"], plan["workload"], plan["retention"]
    options = {
        "target-events-per-second": config["target"], "parallelism": config["parallelism"],
        "taskmanagers": config["taskmanagers"], "slots": config["slots"], "devices": config["devices"],
        "seed": config["seed"], "anomaly-probability": config["anomaly_probability"],
        "late-event-probability": config["late_probability"], "warmup": timing["warmup"],
        "measurement": timing["measurement"], "drain-timeout": timing["drain"],
        "metrics-interval": timing["rest_cadence"], "reconciliation-timeout": timing["reconciliation"],
        "retention-profile": retention["profile"], "retention-bytes": retention["input_bytes_per_partition"],
        "dlq-retention-bytes": retention["dlq_bytes_per_partition"], "probe-interval": .25,
        "probe-period": 16, "probe-timeout": 8, "output": OUTPUT / "runs",
    }
    return [word for key, value in options.items() for word in ("--" + key, str(value))]


def run_one(plan: dict, position: str, run_id: str) -> int:
    args = arguments(workload(plan) + ["--run-id", run_id, "--repeat", str(plan["order"].index(position) + 1)])
    args._stage_9c3b = True
    args._recovery_profile = True
    args._position = position
    args._timing = plan["timing_seconds"]
    signal.signal(signal.SIGTERM, request_stop)
    signal.signal(signal.SIGINT, request_stop)
    os.environ["BENCH_MATRIX_REUSE_IMAGES"] = "1"
    with project_lock(run_id):
        return execute(args, configuration(args) | {"recovery_position": position}, None, RecoveryLive)


def verify_digests(plan: Path) -> None:
    result = run_cmd("shasum", "-a", "256", "-c", str(plan), timeout=30, check=False)
    if result.returncode:
        raise ValueError(f"{plan.name} changed since it was frozen")


def verify_platform() -> dict:
    platform = docker("info", "--format", "{{.OSType}}/{{.Architecture}}")
    if platform not in {"linux/aarch64", "linux/arm64"}:
        raise ValueError("the frozen plan requires native Linux ARM64")
    images = runtime_images()
    if images != {service: f"sha256:{value[1]}|linux/arm64" for service, value in IMAGES.items()}:
        raise ValueError("Docker image IDs or ARM64 platform differ from the previously measured images")
    return {"architecture": platform, "images": images}


def sleep_events(start: float, end: float) -> list[str]:
    log = run_cmd("pmset", "-g", "log", timeout=15).stdout
    relevant = []
    for line in log.splitlines():
        if match := re.match(r"^(\d{4}-\d\d-\d\d \d\d:\d\d:\d\d [+-]\d{4})\s+(Sleep|Wake|DarkWake)\s", line):
            at = datetime.strptime(match[1], "%Y-%m-%d %H:%M:%S %z").timestamp()
            if start <= at <= end:
                relevant.append(line)
    return relevant


def guarded_run(plan: dict, position: str, run_id: str, label: str) -> dict:
    prefix = OUTPUT / label
    start = time()
    wait = str(plan["timing_seconds"]["sleep_guard_cap"])
    with subprocess.Popen(["caffeinate", "-i", "-t", wait], stdout=subprocess.DEVNULL,
                          stderr=subprocess.DEVNULL) as guard:
        try:
            sleep(.4)
            assertions = run_cmd("pmset", "-g", "assertions").stdout
            guard_ok = any(f"pid {guard.pid}(caffeinate)" in line and "PreventUserIdleSystemSleep" in line
                           for line in assertions.splitlines())
            (prefix.with_suffix(".assertions.log")).write_text(assertions)
            if not guard_ok:
                raise ValueError("benchmark-owned idle sleep assertion could not be verified")
            verify_digests(OUTPUT / "plan.sha256")
            verify_digests(OUTPUT / "measurement-code.sha256")
            with prefix.with_suffix(".log").open("x") as stream:
                child = subprocess.Popen([sys.executable, "-m", "benchmarks.recovery_series", "--child",
                                          position, "--run-id", run_id], stdout=stream, stderr=subprocess.STDOUT)
                try:
                    code = child.wait()
                except (KeyboardInterrupt, Interrupted):
                    child.terminate()
                    child.wait(timeout=130)
                    raise
            guard_alive = guard.poll() is None
            return {"exit_code": code, "sleep_guard_verified": guard_ok, "sleep_guard_active_until_end": guard_alive,
                    "sleep_events": sleep_events(start, time())}
        finally:
            guard.terminate()
            guard.wait(timeout=5)


def interrupted_baseline(plan: dict, run_id: str) -> dict:
    previous = read_json(POSITION_FILE)
    baseline = plan["baseline"]
    attempts = previous.get("attempts", [])
    if (previous.get("interrupted_attempts") or
            [(item["position"], item["run_id"]) for item in attempts] !=
            [(position, run_id if position == baseline else None) for position in plan["order"]]):
        raise ValueError("the index does not describe one interrupted baseline and no fault attempts")
    directory = OUTPUT / "runs" / run_id
    initial = read_json(directory / "summary-before-cleanup.json")
    manifest = read_json(directory / "manifest.json")
    if (manifest.get("cleanup") != "removed" or manifest.get("status") == "completed" or
            manifest.get("phases", {}).get("measurement", {}).get("status") != "interrupted" or
            "connect: no such file or directory" not in initial.get("cleanup_error", "") or
            "docker.sock" not in initial.get("cleanup_error", "")):
        raise ValueError("baseline replacement requires a verified interrupted Docker run and successful cleanup")
    with (OUTPUT / "attempt-index-before-resume.json").open("x") as archive:
        archive.write(POSITION_FILE.read_text())
    return {"previous_run_id": run_id, "archive": archive.name, "position": baseline,
            "status": "incomplete_environment",
            "reason": "Docker daemon disappeared during active measurement; no controlled drain or reconciliation"}


def run_series(plan: dict, replace_baseline: str | None = None) -> int:
    plan_sha = hashlib.sha256((OUTPUT / "experiment-plan.json").read_bytes()).hexdigest()
    index: dict = {"attempts": [], "plan_sha256": plan_sha}
    if replace_baseline:
        index["interrupted_attempts"] = [interrupted_baseline(plan, replace_baseline)]
    else:
        with POSITION_FILE.open("x") as stream:
            json.dump(index, stream)
    atomic(POSITION_FILE, index)
    blocked = None
    safety_markers = ("budget", "before live", "below", "oom", "container stopped",
                      "memory limit", "Docker", "discrepancy", "divergence", "ownership")
    try:
        index["runtime"] = verify_platform()
        atomic(OUTPUT / "runtime-verification.json", index["runtime"])
    except (ValueError, RuntimeError) as error:
        blocked = str(error)
    for position in plan["order"]:
        item = {"position": position, "run_id": None, "status": "not_run"}
        index["attempts"].append(item)
        if blocked:
            item["reason"] = blocked
            atomic(POSITION_FILE, index)
            continue
        run_id = str(uuid4())
        item.update(run_id=run_id, status="started", started_at=utc())
        print(json.dumps(item), flush=True)
        atomic(POSITION_FILE, index)
        try:
            label = f"{position}-resumed" if position == plan["baseline"] and replace_baseline else position
            item.update(guarded_run(plan, position, run_id, label))
        except (Interrupted, KeyboardInterrupt) as error:
            item.update(status="aborted", reason=str(error))
            blocked = "series interrupted"
        except (OSError, RuntimeError, subprocess.TimeoutExpired, ValueError) as error:
            item.update(status="incomplete", reason=str(error))
            blocked = item["reason"]
        directory = OUTPUT / "runs" / run_id
        manifest = read_json(directory / "manifest.json")
        summary = read_json(directory / "summary.json")
        if item["status"] == "started":
            item.update(status=manifest.get("status", "incomplete"), reason=summary.get("reason"),
                        cleanup=manifest.get("cleanup"))
            if not item["sleep_guard_active_until_end"] or item["sleep_events"]:
                item.update(status="measurement_invalid", reason="host sleep or idle assertion expired")
                blocked = item["reason"]
            elif (manifest.get("ownership") == "exclusive_compose_project" and item["cleanup"] != "removed"):
                item.update(status="incomplete", reason="owned resources require cleanup")
                blocked = item["reason"]
            elif item["status"] in {"aborted", "failed"} or any(
                    marker.lower() in (item["reason"] or "").lower() for marker in safety_markers):
                blocked = item["reason"] or "run failed before valid measurement"
        if position == plan["baseline"] and not blocked:
            gates = read_json(OUTPUT.parent / "9c3b/experiment-plan.json")["online"]["gates"]
            verdict = evaluate(directory, gates)
            item["baseline_gate"] = (item["status"] == "completed" and verdict["stable"] is True
                                     and verdict["measurement_qualified"] and summary["reconciliation_passed"] is True
                                     and summary["recovery_data_passed"] is True)
            atomic(directory / "baseline-qualification.json", verdict)
            if not item["baseline_gate"]:
                blocked = "R0 did not pass the historical online stability and reconciliation gates"
        item["finished_at"] = utc()
        atomic(POSITION_FILE, index)
        print(json.dumps(item), flush=True)
    return int(any(item["status"] != "completed" for item in index["attempts"]))


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--child", choices=("R0", "R1", "R2", "R3"))
    parser.add_argument("--run-id")
    parser.add_argument("--replace-interrupted-baseline")
    args = parser.parse_args()
    plan = read_json(OUTPUT / "experiment-plan.json")
    if args.child:
        return run_one(plan, args.child, args.run_id)
    signal.signal(signal.SIGTERM, request_stop)
    with project_lock("stage9c5-series"):
        return run_series(plan, args.replace_interrupted_baseline)


if __name__ == "__main__":
    raise SystemExit(main())
