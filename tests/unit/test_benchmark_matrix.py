import json
from pathlib import Path
from uuid import UUID

import pytest

from benchmarks import matrix
from benchmarks.matrix_summary import aggregate, evaluate


def test_plan_contains_27_rotations_and_series_selection():
    plan = matrix.plan([10000, 100, 1000], [4, 2, 1], 3)
    assert len(plan) == 27
    assert [row["parallelism"] for row in plan[:9]] == [1, 2, 4, 2, 4, 1, 4, 1, 2]
    assert [row["repeat"] for row in plan[:9]] == [1] * 3 + [2] * 3 + [3] * 3
    assert {row["target_rate"] for row in matrix.plan([100], [2, 4], 2)} == {100}


def test_dry_run_avoids_process_and_files(capsys, tmp_path, monkeypatch):
    def forbidden(*args, **kwargs):
        pytest.fail("dry-run invoked a process")
    monkeypatch.setattr(matrix, "run_cmd", forbidden)
    path = tmp_path / "matrix"
    assert matrix.main(["--dry-run", "--output", str(path)]) == 0
    assert len(json.loads(capsys.readouterr().out)["runs"]) == 27
    assert not path.exists()


@pytest.mark.parametrize(("code", "child", "expected"), [
    (3, "incomplete", "incomplete"), (1, "failed", "failed"), (130, "aborted", "aborted"),
    (None, "running", "aborted"), (0, "completed", "incomplete"),
])
def test_finalize_preserves_status_and_nullable_results(tmp_path, code, child, expected):
    (tmp_path / "manifest.json").write_text(json.dumps({"status": child, "cleanup": "removed"}))
    attempt = {"run_id": "id"}
    matrix.finalize(attempt, tmp_path, code)
    assert attempt["status"] == expected
    assert attempt["benchmark_status"] == child
    assert attempt["target_achieved"] is None
    assert attempt["telemetry"]["pending"] is None


def test_resume_preserves_history_and_never_reruns_completed(tmp_path, monkeypatch):
    plan = matrix.plan([100], [1, 2, 4], 1)
    monkeypatch.setattr(matrix, "OUTPUT", tmp_path)
    monkeypatch.setattr(matrix, "code_version", lambda: {
        "commit": "commit", "dirty": True, "measurement_code_sha256": "hash"})
    monkeypatch.setattr(matrix, "host_snapshot", lambda: {"competing_load": False})
    states = iter(["completed", "incomplete", "aborted", "completed", "completed"])
    run_ids = []

    def launch(args, output, fd):
        run_ids.append(str(UUID(args[args.index("--run-id") + 1])))
        return 0

    def finalize(attempt, path: Path, code):
        attempt.update(status=next(states), cleanup="removed", stable=None, target_achieved=None, telemetry={"versions": {}, "images": []})

    monkeypatch.setattr(matrix, "launch", launch)
    monkeypatch.setattr(matrix, "finalize", finalize)
    monkeypatch.setattr(matrix, "export", lambda path, manifest: None)
    root = tmp_path / "matrix"
    assert matrix.execute(root, plan, False) == 130
    before = json.loads((root / "matrix-manifest.json").read_text())
    assert matrix.execute(root, plan, True) == 0
    after = json.loads((root / "matrix-manifest.json").read_text())
    assert len(run_ids) == len(set(run_ids)) == 5
    assert before["runs"][0] == after["runs"][0]
    for index in (1, 2):
        history = after["runs"][index]["attempts"]
        assert history[0] == before["runs"][index]["attempts"][0]
        assert history[1]["retry_of"] == history[0]["run_id"]
    with pytest.raises(ValueError):
        matrix.load_matrix(root / "matrix-manifest.json", matrix.plan([1000], [1, 2, 4], 1), True)


def test_summary_uses_run_level_quantiles_and_keeps_failed_attempts():
    data = [{"target_rate": 100, "parallelism": 1, "status": state, "actual_generation": rate,
             "accepted_p50": rate, "api_p95_ms": p95, "api_samples": 10, "api_timeout": 1}
            for state, rate, p95 in [("completed", 99, 200), ("failed", 1, 10), ("completed", 100, 400)]]
    group, = aggregate(data)
    assert group["attempts"] == 3 and group["completed"] == 2
    assert group["api_samples"] == 20 and group["api_timeout"] == 2
    assert group["run_level_statistics"]["api_p95_ms"]["p50"] == 300
    assert group["run_level_statistics"]["accepted_p50"]["min"] == 99


def test_empty_measurement_is_neither_qualified_nor_stable(tmp_path):
    verdict = evaluate(tmp_path, matrix.GATES)
    assert not verdict["measurement_qualified"]
    assert verdict["stable"] is None
