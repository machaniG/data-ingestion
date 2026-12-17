import pytest

from ingestion import cli


def test_run_pipeline_archives_distinct_cloud_run_task_attempt(monkeypatch):
    archived_records = []
    monkeypatch.setenv(
        "DESTINATION__FILESYSTEM__BUCKET_URL",
        "gs://ingestion-data/raw",
    )
    monkeypatch.setenv("GOVERNANCE_BUCKET", "governance")
    monkeypatch.setenv("CLOUD_RUN_EXECUTION", "execution-123")
    monkeypatch.setenv("CLOUD_RUN_TASK_ATTEMPT", "1")
    monkeypatch.setattr(cli, "fetch_german_holidays", lambda **kwargs: object())
    monkeypatch.setattr(
        cli.dlt,
        "pipeline",
        lambda **kwargs: type("Pipeline", (), {"run": lambda self, resources: "loaded"})(),
    )
    monkeypatch.setattr(
        cli,
        "write_governance_artifacts",
        lambda **kwargs: (
            archived_records.append(kwargs["run_record"])
            or {"run_record_uri": "gs://governance/run.json.gz"}
        ),
    )

    cli.run_pipeline(["holidays"], run_id="stable-run-id")

    assert archived_records[0]["execution_id"] == "execution-123-attempt-1"
    assert archived_records[0]["status"] == "SUCCESS"


def test_main_forwards_targets_and_lookback(monkeypatch):
    calls = []
    monkeypatch.setattr(cli, "run_pipeline", lambda **kwargs: calls.append(kwargs))

    cli.main(["--targets", "hourly", "--past-days", "1"])

    assert calls == [
        {
            "targets": ["hourly"],
            "past_days": 1,
            "run_id": None,
            "watermark": None,
        }
    ]


def test_main_rejects_unknown_target():
    with pytest.raises(SystemExit) as error:
        cli.main(["--targets", "not-a-source"])

    assert error.value.code == 2
