"""Plan, run and resume the Smart Factory matrix through the single-run CLI."""

import argparse
from contextlib import contextmanager
import fcntl
import hashlib
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
from uuid import uuid4

from benchmarks.matrix_summary import evaluate, export, read_json
from benchmarks.model import DEFAULT_LIMITS, ROOT
from benchmarks.stack import atomic, docker, run_cmd, utc

RATES = (100, 1000, 10000)
PARALLELISM = (1, 2, 4)
OUTPUT = ROOT / ".venv/stage9-evidence"
GATES = {"minimum_valid_fraction": .4, "minimum_intervals": 18, "minimum_complete_lag_fraction": .9,
         "stable_min_accepted_fraction_of_actual": .95, "stable_backpressure_median_ms_per_second": 100,
         "lag_growth_target_seconds": 2, "pending_growth_target_seconds": 1,
         "competing_cpu_percent": 25, "maximum_collector_round_p95_seconds": 4,
         "maximum_host_process_cpu_p95_seconds": .4}
PARAMETERS = {"taskmanagers": 1, "slots": 4, "devices": 60, "warmup": 60, "measurement": 180,
              "seed": 42, "anomaly_probability": .01, "late_event_probability": 0, "drain_timeout": 115,
              "retention_bytes": 1073741824, "metrics_interval": 4, "probe_interval": .25,
              "probe_period": 16, "probe_timeout": 8, "dashboard": False, "native_linux_arm64": True,
              "checkpoint_interval_ms": 5000, "checkpoint_timeout_ms": 60000,
              "jdbc_batch_size": 500, "jdbc_batch_interval_ms": 500,
              "limits": {name: list(limit) for name, limit in DEFAULT_LIMITS.items() if name != "dashboard"}}
CLI = str(ROOT / "scripts/run_benchmark.sh")


def plan(rates: list[int], parallelisms: list[int], repeats: int) -> list[dict]:
    selected = sorted(set(parallelisms))
    rows = []
    for rate in sorted(set(rates)):
        for repeat in range(1, repeats + 1):
            shift = (repeat - 1) % len(selected)
            for parallelism in selected[shift:] + selected[:shift]:
                rows.append({"order": len(rows) + 1, "target_rate": rate, "parallelism": parallelism,
                             "repeat": repeat, "attempts": []})
    return rows


def command(row: dict, output: Path, run_id: str | None = None) -> list[str]:
    flags = ("taskmanagers", "slots", "devices", "warmup", "measurement", "seed", "anomaly_probability",
             "late_event_probability", "drain_timeout", "retention_bytes", "metrics_interval",
             "probe_interval", "probe_period", "probe_timeout")
    args = [CLI, "--target-events-per-second", str(row["target_rate"]), "--parallelism", str(row["parallelism"]),
            "--repeat", str(row["repeat"]), "--output", str(output)]
    for name in flags:
        args.extend(("--" + name.replace("_", "-"), str(PARAMETERS[name])))
    for name, (cpu, memory) in PARAMETERS["limits"].items():
        args.extend(("--limit", f"{name}={cpu},{memory}"))
    return args + (["--run-id", run_id] if run_id else ["--check"])


def code_version() -> dict:
    paths = run_cmd("git", "ls-files", "-z", "--cached", "--others", "--exclude-standard",
                    "--", "benchmarks", "scripts/run_benchmark.sh", "backend", "producer", "database",
                    "processor", "contracts", "config", "docker-compose.yml", ".env.example").stdout.split("\0")
    digest = hashlib.sha256()
    for name in sorted(set(filter(None, paths))):
        path = ROOT / name
        if path.is_file() and (path.suffix != ".md" or name == ".env.example"):
            digest.update(name.encode() + b"\0" + hashlib.sha256(path.read_bytes()).digest())
    return {"commit": run_cmd("git", "rev-parse", "HEAD").stdout.strip(),
            "dirty": bool(run_cmd("git", "status", "--porcelain").stdout.strip()),
            "measurement_code_sha256": digest.hexdigest()}


def load_matrix(path: Path, rows: list[dict], resume: bool) -> dict:
    if path.exists() != resume:
        raise ValueError("use --resume for an existing matrix, or choose a new --output")
    version = code_version()
    if not resume:
        return {"created_at": utc(), "parameters": PARAMETERS, "gates": GATES,
                "version": version, "runs": [row | {"attempts": []} for row in rows]}
    manifest = json.loads(path.read_text())
    original = [{**row, "attempts": []} for row in manifest["runs"]]
    if (original != rows or manifest["parameters"] != PARAMETERS or manifest["gates"] != GATES or
            manifest["version"]["measurement_code_sha256"] != version["measurement_code_sha256"] or
            manifest["version"]["commit"] != version["commit"]):
        raise ValueError("matrix plan, parameters or source version differ from the saved manifest")
    return manifest


@contextmanager
def lock():
    OUTPUT.mkdir(parents=True, exist_ok=True)
    with (OUTPUT / "matrix.lock").open("a") as stream:
        try:
            fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as error:
            raise ValueError("a matrix or its active child already holds the execution lock") from error
        yield stream.fileno()


def host_snapshot() -> dict:
    arch, os_type, cpus, ram, engine = docker(
        "info", "--format", "{{.Architecture}} {{.OSType}} {{.NCPU}} {{.MemTotal}} {{.ServerVersion}}").split()
    if arch not in {"aarch64", "arm64"} or os_type != "linux":
        raise ValueError("the matrix requires native Linux ARM64 containers")
    if run_cmd("uname", "-m").stdout.strip() not in {"arm64", "aarch64"}:
        raise ValueError("host does not provide native ARM64 execution")
    ids = docker("ps", "-q").split()
    points = []
    for _ in range(2):
        data = docker("stats", "--no-stream", "--format", "{{.CPUPerc}}", *ids) if ids else ""
        points.append(sum(float(value.rstrip("%")) for value in data.splitlines()))
    return {"observed_at": utc(), "architecture": arch, "os": os_type, "cpus": int(cpus),
            "ram_bytes": int(ram), "engine": engine, "foreign_running_containers": len(ids),
            "foreign_cpu_percent_samples": points, "competing_load": max(points) >= GATES["competing_cpu_percent"]}


def finalize(attempt: dict, directory: Path, returncode: int | None) -> None:
    result = read_json(directory / "summary.json")
    child = read_json(directory / "manifest.json")
    status = child.get("status", "running")
    if status == "running":
        status = "aborted" if returncode is None or returncode in (130, -signal.SIGTERM, -signal.SIGINT) else "failed"
    attempt.update(status=status, benchmark_status=child.get("status"), finished_at=utc(),
                   cleanup=child.get("cleanup"), returncode=returncode,
                   target_achieved=result.get("target_achieved"),
                   reconciliation_passed=result.get("reconciliation_passed"))
    verdict = evaluate(directory, GATES)
    attempt.update(verdict)
    if status == "completed" and not verdict["measurement_qualified"]:
        attempt["status"] = "incomplete"


def save(path: Path, manifest: dict) -> None:
    atomic(path, manifest)
    export(path.parent, manifest)


def launch(args: list[str], output: Path, fd: int) -> int:
    with output.open("xb") as log:
        process = subprocess.Popen(args, cwd=ROOT, env={**os.environ, "PYTHON": sys.executable, "BENCH_MATRIX_REUSE_IMAGES": "1"},
                                   stdout=log, stderr=subprocess.STDOUT, pass_fds=(fd,), start_new_session=True)
        def stop(signum: int, _frame) -> None:
            if process.poll() is None:
                process.send_signal(signum)
        previous = {sig: signal.signal(sig, stop) for sig in (signal.SIGINT, signal.SIGTERM)}
        try:
            return process.wait()
        finally:
            for sig, handler in previous.items():
                signal.signal(sig, handler)



def clean_previous(attempt: dict, directory: Path) -> None:
    run_id = attempt["run_id"]
    label = "label=com.docker.compose.project=sf-bench-" + run_id.replace("-", "")
    if any(docker(*args, "--filter", label) for args in
           (("ps", "-aq"), ("volume", "ls", "-q"), ("network", "ls", "-q"))):
        run_cmd(CLI, "--output", str(directory), "--run-id", run_id, "--cleanup", timeout=150,
                env={**os.environ, "PYTHON": sys.executable})
        attempt["cleanup"] = read_json(directory / run_id / "manifest.json").get("cleanup")


def execute(directory: Path, rows: list[dict], resume: bool) -> int:
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / "matrix-manifest.json"
    with lock() as fd:
        manifest = load_matrix(path, rows, resume)
        save(path, manifest)
        for row in manifest["runs"]:
            previous = row["attempts"][-1] if row["attempts"] else None
            if previous and previous["status"] == "running":
                finalize(previous, directory / previous["artifacts"], None)
                save(path, manifest)
            if previous and previous["cleanup"] != "removed":
                clean_previous(previous, directory)
                save(path, manifest)
            if previous and previous["status"] == "completed":
                continue
            snapshot = host_snapshot()
            atomic(directory / "latest-preflight.json", snapshot)
            if snapshot["competing_load"]:
                raise ValueError("competing Docker CPU load exceeded the frozen threshold")
            if code_version()["measurement_code_sha256"] != manifest["version"]["measurement_code_sha256"]:
                raise ValueError("measurement code changed during the matrix")
            run_id = str(uuid4())
            attempt = {"run_id": run_id, "status": "running", "started_at": utc(),
                       "retry_of": previous["run_id"] if previous else None, "artifacts": run_id,
                       "host_preflight": snapshot}
            row["attempts"].append(attempt)
            save(path, manifest)
            print(json.dumps({key: row[key] for key in ("order", "target_rate", "parallelism", "repeat")}
                             | {"run_id": run_id, "status": "running"}), flush=True)
            result = launch(command(row, directory, run_id), directory / f"{run_id}.console.log", fd)
            finalize(attempt, directory / run_id, result)
            if attempt["status"] == "completed":
                signature = {name: attempt["telemetry"][name] for name in ("versions", "images")}
                reference = manifest.setdefault("runtime_signature", signature)
                if reference != signature:
                    attempt.update(status="incomplete", comparability_error="runtime images or versions changed")
            save(path, manifest)
            print(json.dumps({"run_id": run_id, "status": attempt["status"],
                              "stable": attempt["stable"], "target_achieved": attempt["target_achieved"]}), flush=True)
            if attempt["status"] == "aborted" or attempt["cleanup"] == "pending":
                return 130 if attempt["status"] == "aborted" else 3
        return 0 if all(row["attempts"][-1]["status"] == "completed" for row in manifest["runs"]) else 3


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--target-rate", type=int, choices=RATES, action="append")
    parser.add_argument("--parallelism", type=int, choices=PARALLELISM, action="append")
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--output", type=Path, default=OUTPUT / "matrix")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--dry-run", action="store_true")
    mode.add_argument("--check", action="store_true")
    mode.add_argument("--resume", action="store_true")
    args = parser.parse_args(argv)
    if args.repeats < 1:
        parser.error("--repeats must be positive")
    rows = plan(args.target_rate or list(RATES), args.parallelism or list(PARALLELISM), args.repeats)
    if args.dry_run:
        print(json.dumps({"parameters": PARAMETERS, "gates": GATES, "runs": rows}, indent=2))
        return 0
    if args.check:
        results = []
        for row in rows:
            result = run_cmd(*command(row, args.output), env={**os.environ, "PYTHON": sys.executable},
                             check=False)
            results.append({**row, "exit_code": result.returncode,
                            "result": json.loads(result.stdout) if result.stdout.strip() else result.stderr.strip()})
        print(json.dumps({"parameters": PARAMETERS, "checks": results}, indent=2))
        return int(any(row["exit_code"] for row in results))
    if args.target_rate is None:
        parser.error("select an explicit --target-rate for live execution")
    try:
        return execute(args.output.resolve(), rows, args.resume)
    except (OSError, RuntimeError, ValueError, subprocess.TimeoutExpired) as error:
        print(json.dumps({"status": "failed", "error": str(error)}), file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
