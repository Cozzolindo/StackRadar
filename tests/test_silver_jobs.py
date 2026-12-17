import shutil
from datetime import datetime, timezone

import pytest
from pyspark.sql import functions as F

from functions.config import TIMEZONE
from ingestion import extract_remote

pytestmark = pytest.mark.spark

silver_jobs = pytest.importorskip("transformations.silver_jobs")


def make_job(job_id=1, **overrides):
    job = {
        "id": job_id,
        "url": f"https://remotive.com/remote-jobs/{job_id}",
        "title": "  Data Engineer ",
        "company_name": "Acme ",
        "company_logo": "https://remotive.com/job/1/logo",
        "company_logo_url": "https://remotive.com/job/1/logo.png",
        "category": "Data",
        "tags": [" python", "spark "],
        "job_type": "full_time",
        "publication_date": "2026-10-11T20:17:27",
        "candidate_required_location": "Worldwide",
        "salary": "",
        "description": "<p>Build <b>pipelines</b> &amp; models</p>",
    }
    job.update(overrides)
    return job


def ts(day, hour=8):
    return datetime(2026, 10, day, hour, 0, 0, tzinfo=TIMEZONE)


def as_collected(dt):
    # collect() devolve datetimes sem fuso no horário local da máquina, então compara nesse fuso.
    return dt.astimezone().replace(tzinfo=None)


def write_snapshot(jobs, ingested_at):
    envelope = extract_remote.build_envelope({"job-count": len(jobs), "jobs": jobs}, 200, ingested_at)
    return extract_remote.write_bronze(envelope, ingested_at)


@pytest.fixture(autouse=True)
def isolate_data_dir(tmp_path, monkeypatch):
    monkeypatch.setenv("STACKRADAR_DATA_DIR", str(tmp_path))
    return tmp_path


def read_silver(spark):
    return {row.job_id: row for row in spark.read.format("delta").load(str(silver_jobs.silver_path("jobs"))).collect()}


def test_transform_casts_and_cleans(spark):
    write_snapshot([make_job()], ts(21))
    row = silver_jobs.transform(silver_jobs.read_bronze(spark)).collect()[0]

    assert row.source == "remotive"
    assert row.job_id == 1
    assert row.title == "Data Engineer"
    assert row.company_name == "Acme"
    assert row.tags == ["python", "spark"]
    assert row.required_locations == ["Worldwide"]
    assert row.salary_raw is None
    # A Remotive omite o offset; o Spark interpreta como UTC (fuso da sessão).
    assert row.publication_date == as_collected(datetime(2026, 10, 11, 20, 17, 27, tzinfo=timezone.utc))
    # A descrição fica de fora da silver de propósito, por enquanto.
    assert "description" not in row.asDict()
    assert len(row.record_hash) == 64


SALARY_CASES = [
    # texto,                 mín,     máx,     moeda,    período
    ("$25k - $35k",          25000,   35000,   "USD", "year"),
    ("$57K - $67K",          57000,   67000,   "USD", "year"),
    ("$20k -$35k",           20000,   35000,   "USD", "year"),
    ("$35,3k- $52k",         35300,   52000,   "USD", "year"),
    ("$100,000 - $120,000",  100000,  120000,  "USD", "year"),
    ("$20-35k",              20000,   35000,   "USD", "year"),
    ("$3.5k–$5k/month",      3500,    5000,    "USD", "month"),
    ("$50-$75 /hour",        50,      75,      "USD", "hour"),
    ("$14 - $20/hour",       14,      20,      "USD", "hour"),
    ("$14/hour",             14,      14,      "USD", "hour"),
    ("€60k - €70k",          60000,   70000,   "EUR", "year"),
    ("$5000",                5000,    5000,    "USD", None),
    ("R$ 8.000,00/mês",      8000,    8000,    "BRL", "month"),
    ("R$ 6.000 - R$ 9.000 por mês", 6000, 9000, "BRL", "month"),
    ("R$ 50/hora",           50,      50,      "BRL", "hour"),
    ("R$ 120k por ano",      120000,  120000,  "BRL", "year"),
    ("R$ 8 mil mensal",      8000,    8000,    "BRL", "month"),
    ("BRL 1.500,50",         1500.5,  1500.5,  "BRL", None),
    # "plano" não pode ser lido como "ano".
    ("R$ 5.000 + plano de saúde", 5000, 5000,  "BRL", None),
    ("Competitive",          None,    None,    None,  None),
    ("",                     None,    None,    None,  None),
    (None,                   None,    None,    None,  None),
]


def test_parse_salary(spark):
    df = spark.createDataFrame([(c[0],) for c in SALARY_CASES], "raw string")
    got = [tuple(r) for r in df.select(F.col("raw"), *silver_jobs.parse_salary(F.col("raw"))).collect()]

    assert got == [(raw, *(None if v is None else v for v in rest)) for raw, *rest in SALARY_CASES]


@pytest.mark.parametrize("raw, expected", [
    ("Americas, LATAM, Canada, USA timezones", ["Americas", "LATAM", "Canada", "USA timezones"]),
    ("  Europe ,, EMEA , Europe", ["Europe", "EMEA"]),
    ("", []),
    (None, []),
])
def test_transform_splits_required_locations(spark, raw, expected):
    write_snapshot([make_job(candidate_required_location=raw)], ts(21))
    row = silver_jobs.transform(silver_jobs.read_bronze(spark)).collect()[0]

    assert row.required_locations == expected
    # O texto original fica ao lado do array, como no salary_raw.
    assert row.candidate_required_location == (raw.strip() or None if raw else None)


def test_transform_keeps_latest_snapshot_per_job(spark):
    write_snapshot([make_job(title="Old title")], ts(20))
    write_snapshot([make_job(title="New title"), make_job(2)], ts(21))
    rows = {r.job_id: r for r in silver_jobs.transform(silver_jobs.read_bronze(spark)).collect()}

    assert len(rows) == 2
    assert rows[1].title == "New title"


def test_read_bronze_filters_by_ingestion_date(spark):
    write_snapshot([make_job(1)], ts(20))
    write_snapshot([make_job(2)], ts(21))

    df = silver_jobs.read_bronze(spark, "2026-10-21")
    assert [r.job_id for r in silver_jobs.transform(df).collect()] == [2]


def test_validate_rejects_null_and_duplicate_ids(spark):
    good = silver_jobs.transform(spark.createDataFrame([], silver_jobs.BRONZE_SCHEMA))
    assert silver_jobs.validate(good) == 0

    columns = ["source", "job_id", "title"]
    with pytest.raises(ValueError, match="null job_id"):
        silver_jobs.validate(spark.createDataFrame([("remotive", None, "x")], "source string, job_id long, title string"))
    with pytest.raises(ValueError, match="null title"):
        silver_jobs.validate(spark.createDataFrame([("remotive", 1, None)], "source string, job_id long, title string"))
    with pytest.raises(ValueError, match="duplicate"):
        silver_jobs.validate(spark.createDataFrame([("remotive", 1, "a"), ("remotive", 1, "b")], columns))


def test_run_is_idempotent(spark):
    write_snapshot([make_job(1), make_job(2)], ts(21))

    silver_jobs.run(spark, "2026-10-21")
    before = read_silver(spark)
    silver_jobs.run(spark, "2026-10-21")
    after = read_silver(spark)

    assert len(after) == 2
    assert before == after


def test_changed_record_updates_values_but_keeps_first_seen(spark):
    write_snapshot([make_job(1), make_job(2)], ts(20))
    silver_jobs.run(spark, "2026-10-20")

    write_snapshot([make_job(1, salary="$100k"), make_job(2)], ts(21))
    silver_jobs.run(spark, "2026-10-21")
    rows = read_silver(spark)

    changed, unchanged = rows[1], rows[2]
    day20, day21 = as_collected(ts(20)), as_collected(ts(21))

    assert changed.salary_raw == "$100k"
    assert (changed.first_seen_at, changed.last_seen_at, changed.last_updated_at) == (day20, day21, day21)

    assert unchanged.salary_raw is None
    assert (unchanged.first_seen_at, unchanged.last_seen_at, unchanged.last_updated_at) == (day20, day21, day20)


def test_full_rebuild_keeps_seen_window_of_every_snapshot(spark):
    # Silver apagada e reconstruída a partir de toda a bronze de uma vez.
    write_snapshot([make_job(1), make_job(2), make_job(3)], ts(19))
    write_snapshot([make_job(1), make_job(2), make_job(3, title="B")], ts(20))
    write_snapshot([make_job(1, salary="$100k"), make_job(2), make_job(3)], ts(21))

    silver_jobs.run(spark)
    rows = read_silver(spark)
    day19, day21 = as_collected(ts(19)), as_collected(ts(21))

    def window(row):
        return row.first_seen_at, row.last_seen_at, row.last_updated_at

    assert window(rows[1]) == (day19, day21, day21)  # mudou na última coleta
    assert window(rows[2]) == (day19, day21, day19)  # nunca mudou
    assert window(rows[3]) == (day19, day21, day21)  # A -> B -> A: o conteúdo atual voltou no dia 21


def test_full_rebuild_matches_incremental_runs(spark, isolate_data_dir):
    write_snapshot([make_job(1), make_job(2)], ts(19))
    write_snapshot([make_job(1, title="Changed"), make_job(2)], ts(20))
    write_snapshot([make_job(1, title="Changed")], ts(21))

    for day in (19, 20, 21):
        silver_jobs.run(spark, f"2026-10-{day}")
    incremental = read_silver(spark)

    shutil.rmtree(silver_jobs.silver_path("jobs"))
    silver_jobs.run(spark)

    assert read_silver(spark) == incremental


def test_older_backfill_does_not_overwrite_newer_values(spark):
    write_snapshot([make_job(1, title="Newer")], ts(21))
    silver_jobs.run(spark, "2026-10-21")

    write_snapshot([make_job(1, title="Older")], ts(19))
    silver_jobs.run(spark, "2026-10-19")
    row = read_silver(spark)[1]

    assert row.title == "Newer"
    assert row.first_seen_at == as_collected(ts(19))
    assert row.last_seen_at == as_collected(ts(21))


def test_run_adds_new_columns_to_existing_table(spark):
    write_snapshot([make_job(1, salary="$25k - $35k")], ts(21))
    path = str(silver_jobs.silver_path("jobs"))
    # Uma tabela gravada antes de as colunas de salário existirem.
    legacy = [f for f in silver_jobs.SILVER_SCHEMA.fields if not f.name.startswith("salary_") or f.name == "salary_raw"]
    spark.createDataFrame([], silver_jobs.T.StructType(legacy)).write.format("delta").save(path)

    silver_jobs.run(spark, "2026-10-21")
    row = read_silver(spark)[1]

    assert (row.salary_min, row.salary_max, row.salary_period) == (25000, 35000, "year")
