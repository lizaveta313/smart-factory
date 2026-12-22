import asyncio
import json
from uuid import uuid4

import pytest

from benchmarks.metrics import FlinkObserver, summarize_taskmanagers
from benchmarks.model import arguments
from benchmarks.run import configuration, pinned_runtime_required, retry
from benchmarks.stack import Artifacts
from benchmarks.topology import requested, verify_placement, verify_workers


H2 = ["--taskmanagers", "2", "--slots", "2", "--parallelism", "4", "--limit", "taskmanager=1.5,1152",
      "--taskmanager-budget", "3,2304", "--taskmanager-process-mib", "1152"]


def test_per_replica_and_aggregate_limits_and_resume(tmp_path):
    flags = H2 + ["--output", str(tmp_path), "--run-id", str(uuid4())]
    args = arguments(flags)
    config = configuration(args)
    args._stage_9c3b = True
    assert configuration(args) == config
    plan = config["taskmanager_topology"]
    assert plan["per_replica"] == {"cpu": 1.5, "memory_mib": 1152}
    assert plan["aggregate"] == plan["aggregate_ceiling"] == {"cpu": 3, "memory_mib": 2304}
    assert plan["slots_total"] == 4
    directory = tmp_path / config["run_id"]
    evidence = Artifacts(directory, config, None)
    evidence.manifest["status"] = "completed"
    evidence.save()
    assert json.loads((directory / "config.json").read_text())["taskmanager_topology"] == plan
    assert retry(arguments(flags + ["--resume"]), config) == (str(args.run_id), True)
    changed = arguments(flags + ["--resume", "--taskmanager-process-mib", "1100"])
    with pytest.raises(ValueError, match="original run parameters"):
        retry(changed, configuration(changed))


@pytest.mark.parametrize(("flags", "message"), [
    (H2[:-2], "accommodate Flink process sizes"),
    (H2 + ["--taskmanager-budget", "3,2303"], "aggregate CPU/RAM"),
    (H2 + ["--taskmanager-budget", "2.9,2304"], "aggregate CPU/RAM"),
    (H2 + ["--slots", "1"], "invalid rate, topology"),
    (H2 + ["--taskmanager-process-mib", "576"], "at least 982 MiB"),
    (H2 + ["--taskmanager-process-mib", "981"], "at least 982 MiB"),
])
def test_rejects_undersized_topology(flags, message, capsys):
    with pytest.raises(SystemExit) as error:
        arguments(flags)
    assert error.value.code == 2
    assert message in capsys.readouterr().err


def test_registration_and_task_assignment():
    plan = requested(arguments(H2))
    workers = [{"resource_id": name, "status": "running", "oom_killed": False,
                "cpu_limit": 1.5, "memory_limit_bytes": 1152 * 2**20} for name in ("a", "b")]
    registered = [{"id": name, "slotsNumber": 2, "memoryConfiguration": {"totalProcessMemory": 1152 * 2**20}}
                  for name in ("a", "b")]
    verify_workers(workers, registered, plan)
    with pytest.raises(ValueError, match="one-to-one"):
        verify_workers(workers, [registered[0]] * 2, plan)
    with pytest.raises(ValueError, match="per-replica"):
        verify_workers([workers[0], workers[1] | {"cpu_limit": 3}], registered, plan)
    with pytest.raises(ValueError, match="slot count"):
        verify_workers(workers, [registered[0], registered[1] | {"slotsNumber": 3}], plan)
    with pytest.raises(ValueError, match="process memory"):
        verify_workers(workers, [registered[0], registered[1] | {"memoryConfiguration": None}], plan)
    attempts = [{"subtask": index, "status": "RUNNING", "taskmanager-id": "ab"[index % 2], "attempt": 0}
                for index in range(4)]
    source = {"vertex_id": "v", "attempts": attempts, "parallelism": 4}
    assert sorted(map(len, verify_placement({"Source: factory_raw_kafka[1]": source}, {"a", "b"}, 4).values())) == [2, 2]
    for row in attempts:
        row["taskmanager-id"] = "a"
    with pytest.raises(ValueError, match="not every TaskManager"):
        verify_placement({"Source: factory_raw_kafka[1]": source}, {"a", "b"}, 4)
    assert not verify_placement({"Source: factory_raw_kafka[1]": source}, {"a", "b"}, 4,
                                require_all_workers=False)["b"]


def test_ordinary_topology_does_not_require_stage_specific_images():
    args = arguments(H2)
    assert not pinned_runtime_required(args)
    args._stage_9c3b = True
    assert pinned_runtime_required(args)
    args.dashboard = True
    assert not pinned_runtime_required(args)


def test_resource_peak_uses_complete_snapshots_and_null_when_worker_missing():
    workers = [{"container_id": name, "cpu_limit": 1.5, "memory_limit_bytes": 1152 * 2**20} for name in ("a", "b")]
    rows = [{"service": "taskmanager", "container_id": worker, "observed_at": stamp,
             "cpu_percent": cpu, "memory_bytes": memory} for worker, stamp, cpu, memory in (
                 ("a", "1", 150, 1000), ("b", "1", 0, 100), ("a", "2", 30, 200), ("b", "2", 90, 900),
                 ("a", "3", 150, 1100), ("a", "4", None, 150), ("b", "4", 50, 180))]
    result = summarize_taskmanagers(rows, workers)
    assert [row["memory_bytes"] for row in result["snapshots"]] == [1100, 1100, None, 330]
    assert [row["cpu_percent"] for row in result["snapshots"]] == [150, 120, None, None]
    assert result["aggregate"]["cpu_quota_fraction"]["p50"] == pytest.approx(.45)
    assert result["aggregate"]["memory_bytes"]["max"] == 1100
    assert result["aggregate"]["cpu_quota_fraction_spread"]["max"] == 1
    assert result["workers"]["a"]["network_rx_bytes"]["p50"] is None


def test_task_observer_retains_distinct_vertices_with_the_same_name(tmp_path):
    class Client:
        @staticmethod
        def graph(_job):
            return {"a": ("Map", 1), "b": ("Map", 1)}

        async def get(self, endpoint, **_kwargs):
            if endpoint.endswith("/metrics"):
                return []
            if "/vertices/" in endpoint:
                return {"subtasks": [{"subtask": 0, "taskmanager-id": endpoint.rsplit("/", 1)[1]}]}
            return {"state": "RUNNING"}

    observer = FlinkObserver(None, "job", tmp_path)
    observer.client = Client()
    vertices = asyncio.run(observer.details())["vertices"]
    assert {vertex["vertex_id"]: vertex["attempts"][0]["taskmanager-id"]
            for vertex in vertices.values()} == {"a": "a", "b": "b"}
