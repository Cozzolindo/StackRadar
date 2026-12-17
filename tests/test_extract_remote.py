import json
from datetime import datetime

import pytest
import requests
import responses

from functions.config import TIMEZONE
from functions.utils import get_session, hash_data
from ingestion import extract_remote

JOBS = [{"id": 1, "title": "Backend Engineer"}]


@pytest.fixture(autouse=True)
def isolate_data_dir(tmp_path, monkeypatch):
    # Faz todo teste gravar numa pasta descartável, e não na
    # pasta data/ real do projeto.
    monkeypatch.setenv("STACKRADAR_DATA_DIR", str(tmp_path))
    return tmp_path


@pytest.fixture
def session():
    # Sem retries, para os testes de erro HTTP não ficarem esperando o backoff.
    return get_session(retries=0)


def mock_api(jobs=JOBS, status=200):
    responses.add(responses.GET, extract_remote.URL, json={"job-count": len(jobs), "jobs": jobs}, status=status)


@responses.activate
def test_extract_jobs_writes_file_on_first_run(session, isolate_data_dir):
    mock_api()
    file_path = extract_remote.extract_jobs(session)

    assert file_path is not None
    assert file_path.exists()
    assert file_path.parent.parent == isolate_data_dir/"bronze"/"remotive"
    assert (file_path.parent/"_last_hash").exists()

    envelope = json.loads(file_path.read_text())
    assert envelope["payload"]["jobs"] == JOBS
    assert envelope["payload"]["job-count"] == 1


@responses.activate
def test_extract_jobs_uses_hive_partition_and_colon_free_filename(session):
    mock_api()
    file_path = extract_remote.extract_jobs(session)

    today = datetime.now(TIMEZONE).strftime("%Y-%m-%d")
    assert file_path.parent.name == f"ingestion_date={today}"
    assert ":" not in file_path.name
    assert file_path.name.startswith("remotive_")


@responses.activate
def test_extract_jobs_skips_write_when_hash_unchanged(session):
    mock_api()
    mock_api()
    first = extract_remote.extract_jobs(session)
    second = extract_remote.extract_jobs(session)

    assert first is not None
    assert second is None
    assert len(list(first.parent.glob("remotive_*.json"))) == 1


@responses.activate
def test_extract_jobs_writes_new_file_when_payload_changes(session):
    mock_api()
    mock_api(jobs=JOBS + [{"id": 2, "title": "Data Engineer"}])
    first = extract_remote.extract_jobs(session)
    # Execuções no mesmo segundo gerariam o mesmo nome de arquivo; grava a segunda explicitamente.
    later = datetime(2030, 1, 1, 12, 0, 0, tzinfo=TIMEZONE)
    status, payload = extract_remote.fetch_jobs(session)
    second = extract_remote.write_bronze(extract_remote.build_envelope(payload, status, later), later)

    assert first != second
    assert second.read_text().count('"Data Engineer"') == 1


@responses.activate
def test_extract_jobs_raises_on_http_error(session):
    mock_api(status=500)
    with pytest.raises(requests.HTTPError):
        extract_remote.extract_jobs(session)


def test_build_envelope_metadata():
    ingested_at = datetime(2026, 10, 21, 23, 7, 47, tzinfo=TIMEZONE)
    envelope = extract_remote.build_envelope({"jobs": JOBS}, 200, ingested_at)

    assert envelope["_metadata"] == {
        "source": "remotive",
        "endpoint": extract_remote.URL,
        "ingested_at": "2026-10-21T23:07:47-03:00",
        "http_status": 200,
        "record_count": 1,
        "payload_hash": hash_data(JOBS),
    }
    assert envelope["payload"] == {"jobs": JOBS}


def test_write_bronze_partition_follows_ingested_at_date(isolate_data_dir):
    just_before_midnight = datetime(2026, 10, 21, 23, 59, 59, tzinfo=TIMEZONE)
    envelope = extract_remote.build_envelope({"jobs": JOBS}, 200, just_before_midnight)
    file_path = extract_remote.write_bronze(envelope, just_before_midnight)

    assert file_path == (
        isolate_data_dir/"bronze"/"remotive"/"ingestion_date=2026-10-21"/"remotive_20261021T235959-0300.json"
    )
    assert not list(file_path.parent.glob("*.tmp"))
