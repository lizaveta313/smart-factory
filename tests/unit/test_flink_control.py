"""Contract checks for the local Flink submission and REST control plane."""

from dataclasses import replace
from pathlib import Path
from unittest.mock import Mock, patch

import pytest

from processor import submit
from processor.config import JOB_NAME, JobConfig, RecoveryConfig, snapshot_path
from processor.control import FlinkRest, identifier, wait_for

JOB_ID = "a" * 32
TRIGGER = "b" * 32
SNAPSHOT = "/var/lib/flink/checkpoints/job/chk-1/_metadata"
OVERVIEW = {"flink-version": "1.20.6", "taskmanagers": 1, "slots-available": 2}


@pytest.mark.parametrize(("key", "value"), [
    ("FLINK_CHECKPOINT_INTERVAL_MS", "9"),
    ("FLINK_CHECKPOINT_TIMEOUT_MS", "0"),
    ("FLINK_CHECKPOINT_MIN_PAUSE_MS", "-1"),
    ("FLINK_CHECKPOINT_RETAINED_COUNT", "0"),
    ("FLINK_TOLERABLE_CHECKPOINT_FAILURES", "-1"),
    ("FLINK_RESTART_ATTEMPTS", "-1"),
    ("FLINK_RESTART_DELAY_MS", "0"),
    ("FLINK_PARALLELISM", "129"),
])
def test_bad_configuration(key: str, value: str) -> None:
    with pytest.raises(ValueError, match=key):
        JobConfig.from_env({key: value})


@pytest.mark.parametrize("value", [
    "s3://bucket/flink", "file://host/var/lib/flink/a", "file:///tmp/x", "relative/path",
    "/var/lib/flink/savepoints/../checkpoints", "/var/lib/flink/%2e%2e", "/var/lib/flink",
    "/var/lib/flink/a?q=x",
])
def test_bad_snapshot_path(value: str) -> None:
    with pytest.raises(ValueError, match="path"):
        snapshot_path(value)


def test_storage_and_restart_defaults() -> None:
    defaults = RecoveryConfig.from_env({})
    assert snapshot_path("file:/var/lib/flink/savepoints/snapshot").as_uri() == (
        "file:///var/lib/flink/savepoints/snapshot"
    )
    assert defaults.storage_options()["execution.checkpointing.num-retained"] == "2"
    assert defaults.job_options()["execution.checkpointing.interval"] == "5000 ms"
    assert defaults.job_options()["restart-strategy.fixed-delay.attempts"] == "3"
    assert RecoveryConfig.from_env({"FLINK_RESTART_ATTEMPTS": "0"}).restart_attempts == 0
    with pytest.raises(ValueError, match="separate"):
        RecoveryConfig.from_env({"FLINK_SAVEPOINT_DIR": "/var/lib/flink/checkpoints/savepoints"})


@pytest.mark.parametrize(("jobs", "slots", "message"), [
    ([{"name": JOB_NAME, "state": "RESTARTING"}], 2, "already exists"),
    ([], 1, "2 available slots"),
])
def test_preflight(jobs: list[dict], slots: int, message: str) -> None:
    api = Mock(spec=FlinkRest)
    api.request.return_value = OVERVIEW | {"slots-available": slots}
    api.active.return_value = jobs
    with pytest.raises(ValueError, match=message):
        submit.preflight(api, JobConfig.from_env({}))


@pytest.mark.parametrize("restore", [False, True])
def test_fresh_and_explicit_restore(restore: bool) -> None:
    api = Mock(spec=FlinkRest)
    api.request.return_value = OVERVIEW
    api.active.return_value = []
    api.checkpoints.return_value = {"latest": {"restored": {"id": 1, "external_path": SNAPSHOT}}}
    with (patch.object(submit.subprocess, "run") as run,
          patch.object(submit, "snapshot_metadata", return_value=Path(SNAPSHOT)) as metadata):
        run.return_value = Mock(returncode=0, stdout=f"Job has been submitted with JobID {JOB_ID}")
        assert submit.submit_job(api, JobConfig.from_env({}), SNAPSHOT if restore else None) == JOB_ID
        command, = run.call_args.args
        assert ("-s" in command) == restore
        assert ("no_claim" in command) == restore
        assert "allowNonRestoredState" not in " ".join(command)
        assert metadata.call_count == (2 if restore else 0)
    api.wait_state.assert_called_once_with(JOB_ID, "RUNNING")


def test_restore_never_falls_back(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(submit, "snapshot_path", lambda _: tmp_path / "_metadata")
    with patch.object(submit.subprocess, "run") as run:
        with pytest.raises(ValueError, match="snapshot metadata"):
            submit.submit_job(Mock(), JobConfig.from_env({}), SNAPSHOT)
        run.assert_not_called()


def test_restore_requires_rest_evidence() -> None:
    api = Mock(spec=FlinkRest)
    api.request.return_value = OVERVIEW
    api.active.return_value = []
    api.checkpoints.return_value = {"latest": {"restored": None}}
    with (patch.object(submit.subprocess, "run") as run,
          patch.object(submit, "snapshot_metadata", return_value=Path(SNAPSHOT))):
        run.return_value = Mock(returncode=0, stdout=f"Job has been submitted with JobID {JOB_ID}")
        with pytest.raises(ValueError, match="did not confirm restoration"):
            submit.submit_job(api, JobConfig.from_env({}), SNAPSHOT)
        run.assert_called_once()


def test_isolated_group_and_dangerous_cli_arguments(monkeypatch: pytest.MonkeyPatch) -> None:
    config = JobConfig.from_env({})
    with pytest.raises(ValueError, match="isolated"):
        submit.submit_job(Mock(), config, None, trace_results=True)
    with pytest.raises(ValueError, match="stable group"):
        submit.submit_job(Mock(), replace(config, group="stage5c-test-" + JOB_ID), None)
    for arguments in (["cancel"], ["stop"], ["fresh", SNAPSHOT], ["restore"], ["restore", SNAPSHOT, "-n"]):
        monkeypatch.setattr("sys.argv", ["submit", *arguments])
        with pytest.raises(SystemExit) as error:
            submit.main()
        assert error.value.code == 2


def test_job_selection(monkeypatch: pytest.MonkeyPatch) -> None:
    api = FlinkRest()
    response = Mock(return_value={"name": "another-job"})
    monkeypatch.setattr(api, "request", response)
    with pytest.raises(ValueError, match="hexadecimal"):
        api.select("../jobs")
    response.assert_not_called()
    with pytest.raises(ValueError, match="outside"):
        api.select(JOB_ID)
    monkeypatch.setattr(api, "active", lambda: [{"name": JOB_NAME, "jid": JOB_ID}] * 2)
    with pytest.raises(ValueError, match="Specify a job ID"):
        api.select(None)
    assert identifier(JOB_ID.upper()) == JOB_ID


def test_stop_polls_savepoint_and_finished(monkeypatch: pytest.MonkeyPatch) -> None:
    api = FlinkRest()
    response = Mock(side_effect=[
        {"state": "RUNNING"}, {"request-id": TRIGGER}, {"status": {"id": "IN_PROGRESS"}},
        {"status": {"id": "COMPLETED"}, "operation": {"location": SNAPSHOT}}, {"state": "FINISHED"},
    ])
    monkeypatch.setattr(api, "request", response)
    assert api.savepoint(JOB_ID, "file:///var/lib/flink/savepoints", stop=True) == SNAPSHOT
    assert response.call_args_list[1].args[2]["drain"] is False
    assert response.call_args_list[2].args == (f"jobs/{JOB_ID}/savepoints/{TRIGGER}",)


def test_operation_failure_and_terminal_job(monkeypatch: pytest.MonkeyPatch) -> None:
    api = FlinkRest()
    response = Mock(side_effect=[
        {"state": "RUNNING"}, {"request-id": TRIGGER},
        {"status": {"id": "COMPLETED"}, "operation": {"failure-cause": {"stack-trace": "snapshot error"}}},
        {"state": "FAILED"}, {"root-exception": "restore error"},
    ])
    monkeypatch.setattr(api, "request", response)
    with pytest.raises(ValueError, match="snapshot error"):
        api.savepoint(JOB_ID, SNAPSHOT)
    with pytest.raises(ValueError, match="restore error"):
        api.wait_state(JOB_ID, "RUNNING")


def test_checkpoint_history_and_restore_fields(monkeypatch: pytest.MonkeyPatch) -> None:
    api = FlinkRest()
    history = {
        "counts": {"completed": 2, "failed": 1, "restored": 1},
        "latest": {"restored": {"id": 2, "external_path": SNAPSHOT, "is_savepoint": False},
                   "failed": {"id": 3, "failure_message": "expired"}},
        "history": [{"id": 3, "status": "FAILED"}, {"id": 2, "status": "COMPLETED", "external_path": SNAPSHOT}],
    }
    request = Mock(return_value=history)
    monkeypatch.setattr(api, "request", request)
    assert api.checkpoints(JOB_ID) == history
    request.assert_called_once_with(f"jobs/{JOB_ID}/checkpoints")


def test_poll_timeout() -> None:
    with pytest.raises(TimeoutError, match="waiting for trigger"):
        wait_for(lambda: None, "trigger", timeout=0.01)


def test_metrics_use_advertised_operator_scopes(monkeypatch: pytest.MonkeyPatch) -> None:
    api = FlinkRest()
    request = Mock(side_effect=[
        [{"id": "currentInputWatermark"}, {"id": "Timestamps/Watermarks.currentOutputWatermark"},
         {"id": "unrelated"}],
        [{"id": "currentInputWatermark", "value": "1000"},
         {"id": "Timestamps/Watermarks.currentOutputWatermark", "value": "999"}],
    ])
    monkeypatch.setattr(api, "request", request)
    assert api.metrics("subtask", ("currentInputWatermark", "currentOutputWatermark", "unknown")) == {
        "currentInputWatermark": "1000", "Timestamps/Watermarks.currentOutputWatermark": "999",
    }
    assert "unrelated" not in request.call_args.args[0]
    assert "unknown" not in request.call_args.args[0]
