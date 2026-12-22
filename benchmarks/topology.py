"""Verify benchmark TaskManager limits, registration and actual task placement."""

from argparse import Namespace
import json
from subprocess import TimeoutExpired

import httpx

from benchmarks.model import DEFAULT_TM_PROCESS_MIB
from benchmarks.stack import Stack, atomic, docker, utc
from processor.config import JobConfig


def requested(args: Namespace) -> dict:
    cpu, mib = args.limits["taskmanager"]
    cap = getattr(args, "taskmanager_budget", None)
    return {
        "limit_scope": "per_replica",
        "replicas": args.taskmanagers,
        "slots_per_replica": args.slots,
        "slots_total": args.taskmanagers * args.slots,
        "parallelism": args.parallelism,
        "per_replica": {"cpu": cpu, "memory_mib": mib},
        "aggregate": {"cpu": round(cpu * args.taskmanagers, 9), "memory_mib": mib * args.taskmanagers},
        "aggregate_ceiling": {"cpu": cap[0], "memory_mib": cap[1]} if cap else None,
        "process_memory_mib": getattr(args, "taskmanager_process_mib", None) or DEFAULT_TM_PROCESS_MIB,
    }


def enabled(args: Namespace) -> bool:
    return (args.taskmanagers > 1 or getattr(args, "taskmanager_budget", None) is not None
            or getattr(args, "taskmanager_process_mib", None) is not None)


def apply_process_memory(stack: Stack) -> None:
    if size := getattr(stack.args, "taskmanager_process_mib", None):
        stack.env["FLINK_TM_MEMORY"] = f"{size}m"
        stack.settings["FLINK_TM_MEMORY"] = f"{size}m"


def verify_compose(stack: Stack) -> dict:
    plan = requested(stack.args)
    services = json.loads(stack.compose("config", "--format", "json").stdout)["services"]
    worker = services["taskmanager"]
    replicas = int(worker.get("scale", worker.get("deploy", {}).get("replicas", 1)))
    slots = int(worker["environment"]["FLINK_TASK_SLOTS"])
    process_memory = worker["environment"]["FLINK_TM_MEMORY"]
    actual = {"replicas": replicas, "slots_per_replica": slots, "process_memory": process_memory,
              "cpu_per_replica": float(worker["cpus"]), "memory_bytes_per_replica": int(worker["mem_limit"])}
    if (replicas, slots, process_memory, actual["cpu_per_replica"], actual["memory_bytes_per_replica"]) != (
            plan["replicas"], plan["slots_per_replica"], f"{plan['process_memory_mib']}m",
            plan["per_replica"]["cpu"], plan["per_replica"]["memory_mib"] * 2**20):
        raise ValueError(f"resolved Compose TaskManager topology differs from request: {actual}")
    return actual


def verify_workers(workers: list[dict], registered: list[dict], plan: dict) -> None:
    active = {row["resource_id"] for row in workers}
    ids = {row["id"] for row in registered}
    if (len(workers) != plan["replicas"] or len(active) != len(workers)
            or len(registered) != len(ids) or active != ids):
        raise ValueError("TaskManager containers and registrations do not match one-to-one")
    for row in workers:
        if row["status"] != "running" or row["oom_killed"]:
            raise ValueError(f"TaskManager {row['resource_id']} is stopped or OOM-killed")
        if (row["cpu_limit"], row["memory_limit_bytes"]) != (
                plan["per_replica"]["cpu"], plan["per_replica"]["memory_mib"] * 2**20):
            raise ValueError(f"unexpected per-replica limit for TaskManager {row['resource_id']}")
    if any(row["slotsNumber"] != plan["slots_per_replica"] for row in registered):
        raise ValueError("registered TaskManager slot count differs from request")
    if any((row.get("memoryConfiguration") or {}).get("totalProcessMemory") != plan["process_memory_mib"] * 2**20
           for row in registered):
        raise ValueError("registered TaskManager process memory differs from request")


def inspect_workers(stack: Stack) -> dict:
    containers = stack.container_details()
    flink = [row for row in containers if row["service"] in {"taskmanager", "jobmanager"}]
    fields = "{{.Id}}|{{.Name}}|{{.Config.Hostname}}|{{json .Mounts}}"
    if not flink:
        raise ValueError("no Flink containers found")
    identities = {cid: (name.lstrip("/"), host, json.loads(mounts))
                  for cid, name, host, mounts in (line.split("|") for line in
                  docker("inspect", "--format", fields, *(row["container_id"] for row in flink)).splitlines())}
    root = "/var/lib/flink"
    checkpoint_dir = JobConfig.from_env(stack.settings).recovery.checkpoints.as_uri()
    participants = []
    for row in flink:
        name, host, mounts = identities[row["container_id"]]
        participant = row | {"container_name": name, "resource_id": host,
                             "checkpoint_mount": next((mount for mount in mounts if mount["Destination"] == root), None)}
        participants.append(participant)
    workers = [row for row in participants if row["service"] == "taskmanager"]
    with httpx.Client(base_url=stack.address("jobmanager", "8081"), timeout=4, trust_env=False) as client:
        response = client.get("/taskmanagers")
        response.raise_for_status()
        registered = response.json()["taskmanagers"]
    plan = requested(stack.args)
    actual = {"observed_at": utc(), "workers": workers, "registered": registered,
              "slots_total": sum(row["slotsNumber"] for row in registered),
              "aggregate": {"cpu": round(sum(row["cpu_limit"] for row in workers), 9),
                            "memory_bytes": sum(row["memory_limit_bytes"] for row in workers)},
              "checkpoint_storage": {"uri": checkpoint_dir, "mounts": {
                  row["container_id"]: row["checkpoint_mount"] for row in participants}, "verified": False}}
    atomic(stack.directory / "taskmanager-runtime.json", actual)
    verify_workers(workers, registered, plan)
    mounts = [row["checkpoint_mount"] for row in participants]
    if (not checkpoint_dir.startswith(f"file://{root}/") or sum(row["service"] == "jobmanager" for row in flink) != 1
            or any(not mount or mount["Type"] != "volume" or not mount["RW"] for mount in mounts)
            or len({mount["Name"] for mount in mounts}) != 1
            or not mounts[0]["Name"].startswith(f"{stack.project}_")):
        raise ValueError("Flink containers do not share the owned writable checkpoint volume")
    actual["checkpoint_storage"]["verified"] = True
    atomic(stack.directory / "taskmanager-runtime.json", actual)
    return actual


def snapshot_throttling(stack: Stack, workers: list[dict], stage: str) -> None:
    counters = {}
    for worker in workers:
        cid = worker["container_id"]
        row = dict.fromkeys(("nr_periods", "nr_throttled", "throttled_usec", "throttled_time_ns"))
        try:
            data = docker("exec", cid, "sh", "-c",
                          "cat /sys/fs/cgroup/cpu.stat 2>/dev/null || cat /sys/fs/cgroup/cpu/cpu.stat", timeout=4)
        except (RuntimeError, TimeoutExpired):
            pass
        else:
            for line in data.splitlines():
                fields = line.split()
                if len(fields) == 2 and fields[1].isdigit():
                    key = "throttled_time_ns" if fields[0] == "throttled_time" else fields[0]
                    if key in row:
                        row[key] = int(fields[1])
        counters[cid] = row
    atomic(stack.directory / f"taskmanager-throttling-{stage}.json",
           {"observed_at": utc(), "source": "container cgroup cpu.stat (cumulative)", "workers": counters})


def verify_placement(vertices: dict, worker_ids: set[str], parallelism: int,
                     require_all_workers: bool = True) -> dict:
    assigned: dict[str, list[dict]] = {worker: [] for worker in sorted(worker_ids)}
    if not vertices:
        raise ValueError("Flink job returned no vertices")
    for name, vertex in vertices.items():
        attempts = vertex["attempts"]
        size = vertex["parallelism"]
        if (not 1 <= size <= parallelism or len(attempts) != size
                or {item["subtask"] for item in attempts} != set(range(size))
                or any(item["status"] != "RUNNING" or item["taskmanager-id"] not in assigned for item in attempts)):
            raise ValueError(f"vertex {name} has missing, non-running or unregistered subtasks")
        for item in attempts:
            assigned[item["taskmanager-id"]].append({"vertex": name, "vertex_id": vertex["vertex_id"],
                                                     "subtask": item["subtask"], "attempt": item["attempt"]})
    sources = [vertex for name, vertex in vertices.items() if name.startswith("Source: factory_raw_kafka[")]
    if len(sources) != 1 or sources[0]["parallelism"] != parallelism:
        raise ValueError("the Kafka source does not have the requested parallelism")
    if require_all_workers and any(not items for items in assigned.values()):
        raise ValueError("not every TaskManager is executing a subtask")
    return assigned
