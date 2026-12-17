import json
from datetime import datetime
from pathlib import Path

import responses

from functions.config import TIMEZONE, bronze_path, silver_path
from functions.utils import atomic_write_json, atomic_write_text, generate_filename, get_session, hash_data


def test_hash_data_is_order_independent():
    a = {"id": 1, "title": "Engineer"}
    b = {"title": "Engineer", "id": 1}
    assert hash_data(a) == hash_data(b)


def test_hash_data_differs_for_different_payloads():
    a = [{"id": 1, "title": "Engineer"}]
    b = [{"id": 2, "title": "Designer"}]
    assert hash_data(a) != hash_data(b)


def test_hash_data_is_deterministic():
    payload = [{"id": 1, "title": "Engineer"}]
    assert hash_data(payload) == hash_data(payload)


def test_generate_filename_is_colon_free():
    base_path = Path("/tmp/some/base")
    ts = datetime(2026, 10, 21, 23, 7, 47, tzinfo=TIMEZONE)
    result = generate_filename(base_path, "remotive", ts)

    assert result == base_path/"remotive_20261021T230747-0300.json"
    assert ":" not in result.name


def test_atomic_write_json_leaves_no_tmp_file(tmp_path):
    path = tmp_path/"out.json"
    atomic_write_json(path, {"title": "Engenheira de Dados"})

    assert json.loads(path.read_text()) == {"title": "Engenheira de Dados"}
    assert list(tmp_path.iterdir()) == [path]


def test_atomic_write_text_overwrites(tmp_path):
    path = tmp_path/"_last_hash"
    atomic_write_text(path, "a")
    atomic_write_text(path, "b")

    assert path.read_text() == "b"
    assert list(tmp_path.iterdir()) == [path]


def test_paths_follow_data_dir_env(tmp_path, monkeypatch):
    monkeypatch.setenv("STACKRADAR_DATA_DIR", str(tmp_path))

    assert bronze_path("remotive") == tmp_path/"bronze"/"remotive"
    assert silver_path("jobs") == tmp_path/"silver"/"jobs"


@responses.activate
def test_get_session_applies_default_timeout():
    seen = {}

    def callback(request):
        seen["timeout"] = request.req_kwargs["timeout"]
        return 200, {}, "{}"

    responses.add_callback(responses.GET, "https://example.com/", callback=callback)
    get_session(retries=0, timeout=7).get("https://example.com/")

    assert seen["timeout"] == 7
