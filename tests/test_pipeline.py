from datetime import datetime

import pytest

import pipeline
from functions.config import TIMEZONE
from ingestion import extract_remote

pytestmark = pytest.mark.spark


@pytest.fixture(autouse=True)
def isolate_data_dir(tmp_path, monkeypatch):
    monkeypatch.setenv("STACKRADAR_DATA_DIR", str(tmp_path))


def write_snapshot():
    jobs = [
        {"id": 1, "title": "Data Engineer", "company_name": "Acme", "tags": ["python"],
         "candidate_required_location": "LATAM", "salary": "$5k/month", "job_type": "full_time"},
        {"id": 2, "title": "Analyst", "company_name": "Beta", "tags": [],
         "candidate_required_location": "Worldwide", "salary": "", "job_type": "contract"},
    ]
    ingested_at = datetime(2026, 10, 21, 8, 0, tzinfo=TIMEZONE)
    envelope = extract_remote.build_envelope({"job-count": len(jobs), "jobs": jobs}, 200, ingested_at)
    extract_remote.write_bronze(envelope, ingested_at)


def test_run_builds_every_layer(spark, monkeypatch):
    write_snapshot()
    calls = []
    monkeypatch.setattr(extract_remote, "extract_jobs", lambda: calls.append("extract"))

    counts = pipeline.run(spark)

    assert calls == ["extract"]
    assert counts["silver.jobs"] == 2
    assert counts["gold.jobs"] == 2
    assert counts["gold.salary_bands"] == 1


def test_skip_extract_does_not_call_the_api(spark, monkeypatch):
    write_snapshot()
    monkeypatch.setattr(extract_remote, "extract_jobs", lambda: pytest.fail("API called"))

    assert pipeline.run(spark, skip_extract=True)["silver.jobs"] == 2


def test_show_tables_prints_every_output(spark, capsys):
    write_snapshot()
    pipeline.run(spark, skip_extract=True)

    pipeline.show_tables(spark, n=5)
    out = capsys.readouterr().out

    for title in ["bronze.remotive: coletas", "bronze.remotive: vagas", "silver.jobs",
                  "gold.jobs", "gold.salary_bands", "gold.tag_demand", "gold.jobs_by_location"]:
        assert f"=== {title} (" in out
    assert "Data Engineer" in out


def test_steps_build_layers_one_at_a_time(spark, monkeypatch):
    write_snapshot()
    monkeypatch.setattr(extract_remote, "extract_jobs", lambda: pytest.fail("API called"))

    assert pipeline.run_step("silver", spark) == {"silver.jobs": 2}
    gold = pipeline.run_step("gold", spark)
    assert gold["gold.jobs"] == 2
    assert gold["gold.salary_bands"] == 1


def test_main_extract_step_does_not_start_spark(monkeypatch):
    calls = []
    monkeypatch.setattr(extract_remote, "extract_jobs", lambda: calls.append("extract"))
    monkeypatch.setattr(pipeline, "get_spark", lambda *a, **k: pytest.fail("Spark started"))

    pipeline.main(["--step", "extract"])

    assert calls == ["extract"]


def test_main_rejects_step_with_show():
    with pytest.raises(SystemExit):
        pipeline.main(["--step", "gold", "--show"])
