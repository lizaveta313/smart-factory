"""Fail-closed admission for explicitly qualified reconciliation profiles."""

from argparse import Namespace
from hashlib import sha256
import json
from pathlib import Path
from subprocess import TimeoutExpired
from typing import Any

from benchmarks.model import DEFAULT_LIMITS, ROOT
from benchmarks.stack import docker
from benchmarks.topics import DLQ
from producer.kafka_output import MAIN_TOPIC

EVIDENCE_SHA256 = "1faa961899c023fbfb77b222510a0e00cc6bb483b81c6be7f1475f7d145f05a4"
RECONCILIATION_SOURCE = {
    ".env.example": "aee93fc8d68b902cfb685e0c03d921c12cd1195872727620b7fa2ef6d9d13341",
    "benchmarks/reconcile.py": "c09357e6ee6d85e1bae76029472473a7fcbb4ef88b1dea49a932bb239fae9a7a",
    "benchmarks/stack.py": "b33066472fa5cafd4d3c48958b7dcc78819203a8301a5ea5e8150123e97c5d86",
    "benchmarks/topics.py": "7d312246a13c5cefc09c5a97b55cfb12fc2f5d02368cf50725b28db7c6cbe2c5",
    "database/migrations/0001_analytics.sql": "78b18c4e0705f260936dc133e956825326817b3285c9b4d04eeb6e952487d275",
    "database/migrations/0002_window_conflicts.sql": "406888e325f3218b4ac8b512f94375c9729a0a15e93ed03705997a55f96f81b3",
    "processor/models.py": "66d6be0da2223acc6a39cb74307a13cbda16bd21559760aa606ee203308e27cb",
    "producer/kafka_read.py": "6587a27c9518da9612523962e7269ea31edc1fe5f948678ef07cd1948f7c2bd0",
    "producer/requirements.lock": "0cf98615bb590dd2dd6942b3e6e50204d365a467baaea27e528713aef26e46e0",
    "docker-compose.yml": "8b8a9de597e0bc1894508559bc3c13d1209cd6dc88703c183bfd1d32aa32ff01",
}
IMAGES = {
    "kafka": ("apache/kafka", "05b4616e0702ef2729327705d54ad6b50ea70b271c4b730fabd2320789fb7b02"),
    "postgres": ("postgres", "cd0e9518bda5f2ea667ff84d22795d089720c883f288e215d97ce57437e8ef37"),
    "jobmanager": ("sf-benchmark-flink:1.20.6", "4a6c683676ce43c3792fb7c34839c4afea3215235f679acd7dbe0f3f63ba1bdc"),
    "database-init": ("sf-benchmark-database:3.11.18", "3c2f9d49ebc48c8fa8a82441adecb5e17f516a8faa63176cb0cfb3aeb8df0e75"),
    "backend": ("sf-benchmark-backend:3.11.18", "19b6255c3c11a688fd497482926e71964c6e4281b040c1ed44bf898000061e16"),
    "simulator": ("sf-benchmark-producer:3.11.18", "b334be1f6e5f6772b69bb52155390ad0a7251041b3b89dbaa8c372f2941bf97a"),
}
EVIDENCE_9D1_SHA256 = "bf9d6f8b3366deb02c1e6edb4845559f4e86df612b1216f0280b8b68f723a104"
IMAGES_9D1 = {
    'kafka': ('apache/kafka', '05b4616e0702ef2729327705d54ad6b50ea70b271c4b730fabd2320789fb7b02'),
    'postgres': ('postgres', 'cd0e9518bda5f2ea667ff84d22795d089720c883f288e215d97ce57437e8ef37'),
    'jobmanager': ('sf-benchmark-flink:1.20.6', '6023250e308003ee7d9b2c6e0900b75b091cf02ae55bb1dc61a4a0984733a80c'),
    'database-init': ('sf-benchmark-database:3.11.18', '76311dda778d35b049729de43c64df3a0b5b4639528c969e7619e47c95f70eb3'),
    'backend': ('sf-benchmark-backend:3.11.18', '99dad0529b8d1b42d3a386b5d2b304389bd96a1537a6a8f30db01720b5ed7250'),
    'simulator': ('sf-benchmark-producer:3.11.18', 'b7fc1e793c959f668076e458b92b5b432f1b9fa62c035532c5cb5d27af415ee0'),
}


def trusted_images(evidence_digest: str) -> dict[str, tuple[str, str]]:
    if evidence_digest == EVIDENCE_SHA256:
        return IMAGES
    if evidence_digest == EVIDENCE_9D1_SHA256:
        return IMAGES_9D1
    raise ValueError("the evidence does not match an approved SHA-256")


BUDGET = {name: limit for name, limit in DEFAULT_LIMITS.items() if name != "dashboard"}


def image_ref(service: str) -> str:
    name, digest = IMAGES[service]
    return f"{name}@sha256:{digest}" if service in {"kafka", "postgres"} else name


def runtime_images() -> dict[str, str]:
    result = docker("image", "inspect", "--format", "{{.Id}}|{{.Os}}/{{.Architecture}}",
                    *(image_ref(service) for service in IMAGES), timeout=12)
    return dict(zip(IMAGES, result.splitlines(), strict=True))


def vm_memory() -> int:
    result = docker("run", "--rm", "--pull=never", "--network", "none", "--memory", "128m", "--cpus", ".25",
                    "--label", "smart-factory.benchmark.disk-probe=9c3b", "--entrypoint", "cat",
                    image_ref("kafka"), "/proc/meminfo", timeout=15)
    for line in result.splitlines():
        if line.startswith("MemAvailable:"):
            return int(line.split()[1]) * 1024
    raise ValueError("Docker VM MemAvailable could not be read")


def validate_evidence(proof: dict, args: Namespace, retained: dict,
                      images: dict[str, str], *, approved_images: dict[str, tuple[str, str]] = IMAGES) -> None:
    if (args.reconciliation_timeout != 120 or proof["deadline_seconds"] != 120 or
            proof["decision"] != "passed_diagnostic_reconciliation_gate" or
            proof["first_and_repeat_qualified"] != {"D": True, "E": True}):
        raise ValueError("the real reconciliation must qualify at the 120 second deadline")
    if ((args.devices, args.seed, args.anomaly_probability, args.late_event_probability, args.taskmanagers,
            args.slots, args.dashboard) != (60, 42, .01, 0, 1, 4, False) or args.limits != BUDGET or
            getattr(args, "taskmanager_process_mib", None) is not None):
        raise ValueError("resource limits, catalog, topology or generated workload differ from the qualified profile")
    if retained["exposure_seconds"] > proof["required_profile"]["exposure_seconds"]:
        raise ValueError("requested exposure exceeds the qualified full-stack retention horizon")
    expected = {service: f"sha256:{value[1]}|linux/arm64" for service, value in approved_images.items()}
    if expected != images:
        raise ValueError("runtime image IDs or ARM64 platform differ from the approved environment")
    worst = retained["scenarios"]["conservative"]
    ids = {images[service].split("|")[0] for service in ("kafka", "postgres")}
    for label in ("D", "E"):
        scenario = proof["verified_profiles"][label]
        if set(scenario["runtime"]["images"]) != ids:
            raise ValueError(f"{label} Kafka/PostgreSQL runtime differs")
        for topic, count in ((MAIN_TOPIC, 6), (DLQ, 3)):
            observed = scenario["topic_config"][topic]
            requested = retained["topic_config_verified_during_initialization"][topic]
            config = observed["config"]
            if (observed["partitions"] != count or int(requested["retention.ms"]) > int(config["retention.ms"])
                    or requested["retention.bytes"] != config["retention.bytes"]
                    or int(config["retention.bytes"]) <= retained["estimated_max_bytes_by_topic_partition"][topic]):
                raise ValueError(f"unqualified Kafka retention on {topic}")
        passes = scenario["passes"]
        if len(passes) != 2 or [row["first_after_preparation"] for row in passes] != [True, False]:
            raise ValueError(f"{label} requires a first scan and confirming repeat")
        for row in passes:
            if (row["result"] != "passed" or not row["offset_verification"] or row["data_mismatches"] or
                    not 0 < row["wall_seconds"] <= 115 or row["input_count"] < retained["input_records"] or
                    row["control_count"] < retained["control_records"]):
                raise ValueError(f"{label} does not cover the requested input or deadline")
            if label == "D" and (row["dlq_count"] < worst["dlq_records_with_replay"] or
                                 row["dlq_unique_count"] < worst["unique_dlq_coordinates"] or
                                 row["dlq_replay_count"] < worst["unique_dlq_coordinates"] *
                                 (retained["dlq_passes_including_replay"] - 1)):
                raise ValueError("the verified DLQ volume or replay amplification is insufficient")
            if label == "E" and (row["accepted_count"] < retained["input_records"] or
                                 row["sql_result_rows"] < 25426 or
                                 scenario["fixture"]["sql"]["sliding_60s_10s"] < 2046 or
                                 scenario["fixture"]["sql"]["window_conflicts"] != 0):
                raise ValueError("the accepted and PostgreSQL volume is insufficient")


def evidence_admission(args: Namespace, retained: dict) -> dict[str, Any]:
    try:
        path = getattr(args, "high_load_evidence", None)
        if not path:
            raise ValueError("pass a verified Stage 9C.3A or 9D.1 artifact with --high-load-evidence")
        raw = Path(path).read_bytes()
        digest = sha256(raw).hexdigest()
        approved_images = trusted_images(digest)
        files = {path: sha256((ROOT / path).read_bytes()).hexdigest() for path in RECONCILIATION_SOURCE}
        if files != RECONCILIATION_SOURCE:
            raise ValueError("the reconciliation implementation differs from the accepted measurement")
        images = runtime_images()
        validate_evidence(json.loads(raw), args, retained, images, approved_images=approved_images)
    except (OSError, ValueError, KeyError, TypeError, RuntimeError, TimeoutExpired) as error:
        return {"decision": "blocked_before_live_load", "reason": str(error)}
    return {"decision": "admitted_diagnostic", "evidence_sha256": digest,
            "reconciliation_source_sha256": files, "runtime_images": images}


def require_deployed_runtime(containers: list[dict], limits: dict,
                             approved_images: dict[str, tuple[str, str]] = IMAGES) -> None:
    for row in containers:
        service = row["service"]
        image_key = "jobmanager" if service == "taskmanager" else service
        if image_key not in approved_images or row["image_id"] != "sha256:" + approved_images[image_key][1]:
            raise ValueError(f"unexpected deployed image for {service}")
        wanted_cpu, wanted_mib = limits[service]
        if (row["cpu_limit"], row["memory_limit_bytes"]) != (wanted_cpu, wanted_mib * 2**20):
            raise ValueError(f"unexpected deployed resource limits for {service}")


def require_deployed_topics(topics: dict, evidence_path: str, expected_digest: str = EVIDENCE_SHA256) -> None:
    trusted_images(expected_digest)
    raw = Path(evidence_path).read_bytes()
    if sha256(raw).hexdigest() != expected_digest:
        raise ValueError("the evidence changed after preflight")
    expected = json.loads(raw)["verified_profiles"]["D"]["topic_config"]
    if topics != expected:
        raise ValueError("deployed Kafka topic settings differ from the qualified profile")
