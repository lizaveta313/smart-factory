import json
import os
from pathlib import Path
import subprocess
from typing import Any

import pytest

ROOT = Path(__file__).resolve().parents[2]
pytestmark = pytest.mark.compose


def resolve(*options: str, **settings: str) -> dict[str, Any]:
    result = subprocess.run(
        ("docker", "compose", "--env-file", ".env.example", *options, "config", "--format", "json"),
        cwd=ROOT,
        env=os.environ | settings,
        check=True,
        capture_output=True,
        text=True,
        timeout=15,
    )
    return json.loads(result.stdout)


def test_default_compose_topology() -> None:
    config = resolve(COMPOSE_PROFILES="")
    services = config["services"]
    assert services.keys() == {"kafka", "postgres", "jobmanager", "taskmanager"}
    assert config["networks"]["factory"]["internal"] is True
    for service in ("kafka", "postgres"):
        assert "ports" not in services[service]
        assert services[service]["networks"].keys() == {"factory"}
    assert services["kafka"]["environment"]["KAFKA_AUTO_CREATE_TOPICS_ENABLE"] == "false"
    assert services["kafka"]["environment"]["KAFKA_CONTROLLER_QUORUM_VOTERS"] == "1@kafka:9093"
    assert services["taskmanager"]["scale"] == 1
    assert services["taskmanager"]["environment"]["FLINK_TASK_SLOTS"] == "2"
    assert services["jobmanager"]["environment"]["FLINK_PARALLELISM"] == "2"
    assert services["jobmanager"]["environment"]["FLINK_DEDUP_TTL_MS"] == "120000"
    assert services["taskmanager"]["image"] == services["jobmanager"]["image"]
    assert services["taskmanager"]["volumes"] == services["jobmanager"]["volumes"]
    assert services["taskmanager"]["depends_on"]["jobmanager"]["condition"] == "service_healthy"


def test_profiles_ports_and_scaling() -> None:
    config = resolve(
        "--profile", "apps", "--profile", "tooling", "--profile", "kafka",
        FLINK_TASKMANAGERS="2", FLINK_TASK_SLOTS="3", DEVICE_COUNT="27", LATE_QUEUE_CAPACITY="2",
        FLINK_DEDUP_TTL_MS="2000",
    )
    services = config["services"]
    producer = services["producer"]
    assert producer["profiles"] == ["tooling"]
    assert not producer.get("depends_on")
    assert producer["environment"]["DEVICE_COUNT"] == "27"
    assert producer["environment"]["LATE_QUEUE_CAPACITY"] == "2"
    init = services["kafka-init"]
    kafka_producer = services["kafka-producer"]
    assert init["depends_on"]["kafka"]["condition"] == "service_healthy"
    assert kafka_producer["depends_on"]["kafka-init"]["condition"] == "service_completed_successfully"
    assert kafka_producer["command"] == ["--sink", "kafka"]
    assert kafka_producer["profiles"] == init["profiles"] == ["kafka"]
    assert kafka_producer["image"] == producer["image"] == init["image"]
    assert kafka_producer["stop_grace_period"] == "50s"
    for service, port in (("jobmanager", 8081), ("backend", 8000), ("dashboard", 8501)):
        published = services[service]["ports"][0]
        assert "interfaces" in services[service]["networks"]
        assert published["host_ip"] == "127.0.0.1"
        assert published["target"] == port
    assert services["taskmanager"]["scale"] == 2
    assert services["taskmanager"]["environment"]["FLINK_TASK_SLOTS"] == "3"
    assert services["taskmanager"]["environment"]["FLINK_DEDUP_TTL_MS"] == "2000"
    assert "container_name" not in services["taskmanager"]


def test_persistence_profile_and_writer_credentials() -> None:
    config = resolve(
        "--profile", "persistence", COMPOSE_PROFILES="", DEVICE_COUNT="27",
        POSTGRES_USER="stage6_admin", POSTGRES_PASSWORD="sample-admin",
        POSTGRES_WRITER_USER="stage6_writer", POSTGRES_WRITER_PASSWORD="sample-writer",
    )
    services = config["services"]
    init = services["database-init"]
    retention = services["database-retention"]
    assert init["networks"].keys() == retention["networks"].keys() == {"factory"}
    assert init["depends_on"]["postgres"]["condition"] == "service_healthy"
    assert retention["depends_on"]["database-init"]["condition"] == "service_completed_successfully"
    assert init["environment"]["DEVICE_COUNT"] == "27"
    assert init["environment"]["POSTGRES_USER"] == "stage6_admin"
    writer = services["jobmanager"]["environment"]
    assert writer["POSTGRES_USER"] == "stage6_writer" and writer["POSTGRES_PASSWORD"] == "sample-writer"
    assert "POSTGRES_PASSWORD" not in services["taskmanager"]["environment"]
    assert retention["environment"]["POSTGRES_RETENTION_INTERVAL_SECONDS"] == "3600"


def test_dashboard_only_receives_http_configuration() -> None:
    dashboard = resolve("--profile", "apps", COMPOSE_PROFILES="")["services"]["dashboard"]
    assert dashboard["profiles"] == ["apps"]
    assert dashboard["networks"].keys() == {"interfaces"}
    assert dashboard["environment"] == {
        "API_BASE_URL": "http://backend:8000",
        "API_TIMEOUT_SECONDS": "4",
        "DASHBOARD_REFRESH_INTERVAL_SECONDS": "5",
        "DASHBOARD_MAX_PAGES": "5",
        "DASHBOARD_MAX_ROWS": "500",
    }
    assert "/_stcore/health" in dashboard["healthcheck"]["test"][-1]
