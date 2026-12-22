"""Docker Compose ownership, resource checks and evidence export."""

import argparse
from contextlib import contextmanager
from datetime import UTC, datetime
import fcntl
import ipaddress
import json
import os
from pathlib import Path
import platform
import re
import secrets
import shutil
import signal
import socket
import subprocess
from time import monotonic
from typing import Any, Iterator

from benchmarks.model import ROOT, controls
from benchmarks.topics import DLQ, specifications


def utc() -> str:
    return datetime.now(UTC).isoformat()


def atomic(path: Path, data: Any) -> None:
    temporary = path.with_suffix(path.suffix + ".tmp")
    with temporary.open("w") as stream:
        json.dump(data, stream, indent=2, allow_nan=False)
        stream.write("\n")
        stream.flush()
        os.fsync(stream.fileno())
    temporary.replace(path)


def append(path: Path, data: dict) -> None:
    with path.open("a") as stream:
        stream.write(json.dumps(data, allow_nan=False, separators=(",", ":")) + "\n")


class Interrupted(Exception):
    pass


class Incomplete(Exception):
    pass



@contextmanager
def project_lock(run_id: str) -> Iterator[None]:
    directory = ROOT / ".venv/stage9-locks"
    directory.mkdir(parents=True, exist_ok=True)
    with (directory / f"{run_id}.lock").open("a") as stream:
        try:
            fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as error:
            raise ValueError(f"benchmark command already active for RUN_ID {run_id}") from error
        yield


class Artifacts:
    def __init__(self, path: Path, config: dict, parent: str | None) -> None:
        path.mkdir(parents=True, exist_ok=False)
        self.path = path
        self.manifest = {"run_id": config["run_id"], "repeat": config["repeat"], "retry_of": parent,
                         "created_at": utc(), "status": "running", "phases": {},
                         "project": "sf-bench-" + config["run_id"].replace("-", ""),
                         "ownership": "unclaimed", "resources": {}, "cleanup": "not_started",
                         "retry_required": True}
        topics = specifications(config.get("retention_bytes"), config.get("dlq_retention_bytes"))
        self.manifest["dlq_retention_bytes"] = int(topics[DLQ].config["retention.bytes"])
        atomic(path / "config.json", config)
        self.save()

    def save(self) -> None:
        self.manifest["updated_at"] = utc()
        self.manifest["artifacts"] = sorted({item.name for item in self.path.iterdir()} | {"manifest.json"})
        atomic(self.path / "manifest.json", self.manifest)

    @contextmanager
    def phase(self, name: str) -> Iterator[None]:
        since = monotonic()
        row = {"started_at": utc(), "status": "running"}
        self.manifest["phases"][name] = row
        self.save()
        print(json.dumps({"phase": name, "observed_at": row["started_at"]}), flush=True)
        try:
            yield
        except BaseException:
            row["status"] = "interrupted"
            raise
        else:
            row["status"] = "completed"
        finally:
            row.update(ended_at=utc(), duration_seconds=monotonic() - since)
            self.save()


def run_cmd(*args: str, env: dict | None = None, timeout: float = 20,
            check: bool = True) -> subprocess.CompletedProcess[str]:
    with subprocess.Popen(args, cwd=ROOT, env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                          text=True, start_new_session=True) as process:
        try:
            stdout, stderr = process.communicate(timeout=timeout)
        except BaseException:
            try:
                os.killpg(process.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            process.communicate()
            raise
    if check and process.returncode:
        # Command arguments can carry generated credentials.
        raise RuntimeError(f"{' '.join(args[:2])} exited {process.returncode}: {stderr.strip()[-1800:]}")
    return subprocess.CompletedProcess(args, process.returncode, stdout, stderr)


def docker_env() -> dict[str, str]:
    return {key: value for key, value in os.environ.items()
            if key in {"PATH", "HOME", "DOCKER_CONFIG", "SYSTEMROOT", "TMPDIR"}}


def docker(*args: str, **kwargs: Any) -> str:
    return run_cmd("docker", *args, env=docker_env(), **kwargs).stdout.strip()


def select_subnets(existing: list[str]) -> list[str]:
    occupied = [ipaddress.ip_network(value) for value in existing if value]
    result = []
    for network in ipaddress.ip_network("10.245.0.0/16").subnets(new_prefix=27):
        if not any(item.version == 4 and network.overlaps(item) for item in occupied):
            result.append(str(network))
            if len(result) == 2:
                return result
    raise RuntimeError("no two free benchmark subnets in 10.245.0.0/16")


def disk_available(path: Path) -> int:
    parent = next(item for item in (path, *path.parents) if item.exists())
    return shutil.disk_usage(parent).free


def budget(args: argparse.Namespace, disk_path: Path) -> dict:
    endpoint = docker("context", "inspect", "--format", "{{.Endpoints.docker.Host}}")
    if not endpoint.startswith(("unix://", "npipe://")):
        raise ValueError("the benchmark requires a local Docker Engine endpoint for loopback probes")
    info = json.loads(docker("info", "--format", "{{json .}}"))
    active = docker("ps", "-q").split()
    from benchmarks.metrics import bytes_value
    memory_samples = []
    cpu_samples = []
    for _ in range(2):
        occupied = docker("stats", "--no-stream", "--format", "{{.MemUsage}}|{{.CPUPerc}}",
                          *active, timeout=20) if active else ""
        rows = [line.split("|") for line in occupied.splitlines()]
        memory_samples.append(sum(bytes_value(memory.split("/")[0]) or 0 for memory, _ in rows))
        cpu_samples.append(sum(float(cpu.rstrip("%")) for _, cpu in rows))
    other_bytes = max(memory_samples)
    requested_mem = sum(memory * (args.taskmanagers if name == "taskmanager" else 1)
                        for name, (_, memory) in args.limits.items()) * 2**20
    requested_cpus = sum(cpu * (args.taskmanagers if name == "taskmanager" else 1)
                         for name, (cpu, _) in args.limits.items())
    free = disk_available(disk_path)
    errors = []
    if requested_mem + other_bytes + 512 * 2**20 > info["MemTotal"] or requested_cpus > info["NCPU"]:
        errors.append("benchmark limits plus current Docker usage exceed the Docker CPU/RAM budget")
    result = {"host": {"os": platform.system(), "release": platform.mac_ver()[0] or platform.release(),
                       "architecture": platform.machine(), "cpus": os.cpu_count(),
                       "memory_bytes": host_memory(), "artifact_disk_free_bytes": free,
                       "load_average": list(os.getloadavg()) if hasattr(os, "getloadavg") else None},
              "docker": {"engine": info["ServerVersion"], "compose": docker("compose", "version", "--short"),
                         "os": info["OSType"], "architecture": info["Architecture"], "cpus": info["NCPU"],
                         "memory_bytes": info["MemTotal"], "other_container_memory_bytes": other_bytes,
                         "other_running_containers": len(active), "other_cpu_percent_samples": cpu_samples},
              "requested_limits": {"memory_bytes": requested_mem, "cpus": requested_cpus}, "errors": errors}
    result["host"]["available_memory_estimate_bytes"] = host_available_memory()
    return result


def docker_disk_probe() -> int:
    image = docker("compose", "--env-file", str(ROOT / ".env.example"), "-f", str(ROOT / "docker-compose.yml"),
                   "config", "--images", "kafka")
    output = docker("run", "--rm", "--pull=never", "--network", "none", "--memory", "64m", "--cpus", ".25",
                    "--label", "smart-factory.benchmark.disk-probe=true", "--entrypoint", "df",
                    image, "-Pk", "/", timeout=20)
    return int(output.splitlines()[-1].split()[3]) * 1024


def host_memory() -> int | None:
    if platform.system() == "Darwin":
        output = run_cmd("sysctl", "-n", "hw.memsize", check=False).stdout.strip()
        return int(output) if output.isdigit() else None
    if hasattr(os, "sysconf"):
        return os.sysconf("SC_PHYS_PAGES") * os.sysconf("SC_PAGE_SIZE")
    return None


def host_available_memory() -> int | None:
    if platform.system() == "Darwin":
        output = run_cmd("vm_stat", check=False).stdout
        page = re.search(r"page size of (\d+) bytes", output)
        counters = re.findall(r"^Pages (?:free|inactive|speculative):\s+(\d+)\.", output, re.MULTILINE)
        if page and len(counters) == 3:
            return int(page[1]) * sum(map(int, counters))
    if platform.system() == "Linux":
        output = Path("/proc/meminfo").read_text()
        available = re.search(r"^MemAvailable:\s+(\d+) kB", output, re.MULTILINE)
        if available:
            return int(available[1]) * 1024
    return None


def settings(args: argparse.Namespace) -> dict[str, str]:
    defaults = dict(line.split("=", 1) for line in (ROOT / ".env.example").read_text().splitlines()
                    if line and not line.startswith("#"))
    return defaults | {
        "POSTGRES_PASSWORD": secrets.token_hex(24), "POSTGRES_READER_PASSWORD": secrets.token_hex(24),
        "COMPOSE_PROJECT_NAME": "sf-bench-" + args.run_id.hex,
        "FLINK_KAFKA_GROUP_ID": "sf-bench-" + args.run_id.hex,
        "DEVICE_COUNT": str(args.devices), "EVENTS_PER_SECOND": str(args.target_events_per_second),
        "RANDOM_SEED": str(args.seed), "RUN_ID": str(args.run_id), "FLINK_UI_PORT": "0", "BACKEND_PORT": "0",
        "DASHBOARD_PORT": "0", "ANOMALY_PROBABILITY": str(args.anomaly_probability),
        "LATE_EVENT_PROBABILITY": str(args.late_event_probability), "FLINK_PARALLELISM": str(args.parallelism),
        "FLINK_TASKMANAGERS": str(args.taskmanagers), "FLINK_TASK_SLOTS": str(args.slots),
        "BENCH_WARMUP": str(args.warmup), "BENCH_MEASUREMENT": str(args.measurement),
        "BENCH_INPUT_RETENTION_BYTES": str(args.retention_bytes or ""),
        "BENCH_DLQ_RETENTION_BYTES": str(args.dlq_retention_bytes or ""),
        "BENCH_START": "", "BENCH_KAFKA_HOST_PORT": "0", "BENCH_CATALOG_COUNT": str(controls(args.devices)[3]),
    }


class Stack:
    def __init__(self, args: argparse.Namespace, directory: Path) -> None:
        self.args = args
        self.directory = directory
        self.settings = settings(args)
        self.project = self.settings["COMPOSE_PROJECT_NAME"]
        self.env = docker_env()
        self.env.update(self.settings)
        self.overlay = directory / "compose.benchmark.json"
        self.prefix = ("docker", "compose", "--env-file", "/dev/null", "-p", self.project,
                       "-f", str(ROOT / "docker-compose.yml"), "-f", str(self.overlay),
                       "--profile", "kafka", "--profile", "persistence", "--profile", "apps")

    def scrub(self, value: str) -> str:
        for secret in (self.settings["POSTGRES_PASSWORD"], self.settings["POSTGRES_READER_PASSWORD"]):
            value = value.replace(secret, "<redacted>")
        value = re.sub(r"(?<![a-f0-9])[a-f0-9]{48}(?![a-f0-9])", "<redacted>", value)
        for path in (str(ROOT), str(Path.home())):
            value = value.replace(path, "<local-path>")
        return value

    def compose(self, *args: str, timeout: float = 45, check: bool = True) -> subprocess.CompletedProcess[str]:
        return run_cmd(*self.prefix, *args, timeout=timeout, check=check, env=self.env)

    def verify_unused(self) -> None:
        label = f"label=com.docker.compose.project={self.project}"
        if any(docker(*args) for args in (("ps", "-aq", "--filter", label),
                                       ("volume", "ls", "-q", "--filter", label),
                                       ("network", "ls", "-q", "--filter", label))):
            raise ValueError("Compose project already owns Docker resources; choose a fresh RUN_ID")

    def configure(self) -> list[str]:
        networks = docker("network", "ls", "-q").split()
        subnets = []
        for start in range(0, len(networks), 60):
            subnets.extend(docker("network", "inspect", "--format",
                                  "{{range .IPAM.Config}}{{println .Subnet}}{{end}}",
                                  *networks[start:start + 60]).split())
        chosen = select_subnets(subnets)
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            self.env["BENCH_KAFKA_HOST_PORT"] = str(sock.getsockname()[1])
        services: dict[str, Any] = {
            "kafka": {"ports": ["127.0.0.1:${BENCH_KAFKA_HOST_PORT}:9094"],
                      "environment": {
                          "KAFKA_LISTENERS": "BROKER://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093,MONITOR://0.0.0.0:9094",
                          "KAFKA_ADVERTISED_LISTENERS": "BROKER://kafka:9092,MONITOR://127.0.0.1:${BENCH_KAFKA_HOST_PORT}",
                          "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP": "BROKER:PLAINTEXT,CONTROLLER:PLAINTEXT,MONITOR:PLAINTEXT",
                      },
                      "networks": ["interfaces"]},
            "jobmanager": {"image": "sf-benchmark-flink:1.20.6",
                           "environment": {"DEVICE_COUNT": "${BENCH_CATALOG_COUNT}"}},
            "taskmanager": {"image": "sf-benchmark-flink:1.20.6",
                            "environment": {"DEVICE_COUNT": "${BENCH_CATALOG_COUNT}"}},
            "database-init": {"image": "sf-benchmark-database:3.11.18",
                              "environment": {"DEVICE_COUNT": "${BENCH_CATALOG_COUNT}"}},
            "kafka-init": {"image": "sf-benchmark-producer:3.11.18",
                           "entrypoint": ["python3", "-m", "benchmarks.topics"],
                           "volumes": ["./benchmarks:/app/benchmarks:ro"],
                           "environment": {"BENCH_INPUT_RETENTION_BYTES": "${BENCH_INPUT_RETENTION_BYTES}",
                                           "BENCH_DLQ_RETENTION_BYTES": "${BENCH_DLQ_RETENTION_BYTES}"}},
            "backend": {"image": "sf-benchmark-backend:3.11.18"},
            "dashboard": {"image": "sf-benchmark-dashboard:3.11.18"},
            "simulator": {"image": "sf-benchmark-producer:3.11.18", "pull_policy": "never",
                          "init": True, "stop_grace_period": "30s", "networks": ["factory"],
                          "entrypoint": ["python3", "-m", "benchmarks.simulator"],
                          "volumes": ["./benchmarks:/app/benchmarks:ro"],
                          "environment": {key: "${" + key + "}" for key in (
                              "DEVICE_COUNT", "EVENTS_PER_SECOND", "ANOMALY_PROBABILITY", "RANDOM_SEED", "RUN_ID",
                              "LATE_EVENT_PROBABILITY", "BENCH_WARMUP", "BENCH_MEASUREMENT")}
                          | {"START_TIME_UTC": "${BENCH_START}"}},
        }
        for name, (cpu, memory) in self.args.limits.items():
            services.setdefault(name, {}).update(cpus=cpu, mem_limit=f"{memory}m")
        atomic(self.overlay, {"services": services, "networks": {
            name: {"ipam": {"config": [{"subnet": subnet}]}}
            for name, subnet in zip(("factory", "interfaces"), chosen, strict=True)}})
        self.compose("config", "--quiet")
        return chosen

    @property
    def bootstrap(self) -> str:
        return "127.0.0.1:" + self.env["BENCH_KAFKA_HOST_PORT"]

    def address(self, name: str, port: str) -> str:
        value = self.compose("port", name, port).stdout.strip()
        if not value.startswith("127.0.0.1:"):
            raise ValueError(f"{name} did not bind to IPv4 loopback")
        return "http://" + value

    def capture(self, name: str, *args: str, timeout: float = 45) -> str:
        result = self.compose(*args, timeout=timeout, check=False)
        (self.directory / name).write_text(self.scrub(result.stdout + result.stderr))
        if result.returncode:
            raise RuntimeError(f"{args[0]} returned {result.returncode}; see {name}")
        return result.stdout.strip()

    def ids(self) -> list[str]:
        return self.compose("ps", "-aq").stdout.split()

    def container_details(self) -> list[dict]:
        ids = self.ids()
        if not ids:
            return []
        values = docker("inspect", "--format",
                        '{{json (index .Config.Labels "com.docker.compose.service")}}|{{.Id}}|{{.Image}}|'
                        '{{.HostConfig.NanoCpus}}|{{.HostConfig.Memory}}|{{.State.Status}}|'
                        '{{.State.OOMKilled}}|{{.State.ExitCode}}', *ids)
        contents = []
        for line in values.splitlines():
            service, cid, image, cpu, memory, status, oom, code = line.split("|")
            contents.append({"service": json.loads(service), "container_id": cid, "image_id": image,
                             "cpu_limit": int(cpu) / 1e9, "memory_limit_bytes": int(memory),
                             "status": status, "oom_killed": oom == "true", "exit_code": int(code)})
        return contents

    def images(self, containers: list[dict]) -> dict:
        images = {row["image_id"] for row in containers}
        if not images:
            return {}
        lines = docker("image", "inspect", "--format", "{{.Id}}|{{.Os}}|{{.Architecture}}|{{json .RepoDigests}}",
                       *sorted(images))
        architecture = {"aarch64": "arm64", "x86_64": "amd64"}.get(platform.machine(), platform.machine())
        return {image: {"os": os_name, "architecture": arch, "native": arch == architecture,
                        "repo_digests": json.loads(digests)}
                for image, os_name, arch, digests in (line.split("|") for line in lines.splitlines())}

    def sql(self, statement: str, timeout: float = 30) -> str:
        return self.compose("exec", "-T", "postgres", "psql", "-XAtq", "-v", "ON_ERROR_STOP=1",
                            "-U", "smart_factory", "-d", "smart_factory", "-c", statement, timeout=timeout).stdout.strip()

    def disk_bytes(self) -> int:
        result = self.compose("exec", "-T", "kafka", "df", "-Pk", "/var/lib/kafka/data", timeout=6)
        return int(result.stdout.splitlines()[-1].split()[3]) * 1024

    def inventory(self) -> dict:
        label = f"label=com.docker.compose.project={self.project}"
        return {"containers": self.container_details(),
                "volumes": docker("volume", "ls", "-q", "--filter", label).split(),
                "networks": docker("network", "ls", "--format", "{{.Name}}", "--filter", label).split()}
