from datetime import date, datetime

import pytest

pytestmark = pytest.mark.spark

gold_jobs = pytest.importorskip("transformations.gold_jobs")
silver_jobs = pytest.importorskip("transformations.silver_jobs")

DAY_1 = datetime(2026, 10, 1, 9, 0)
DAY_11 = datetime(2026, 10, 11, 9, 0)

FX = [
    ("BRL", 1.0, date(2026, 12, 9), "fixed"),
    ("USD", 5.0, date(2026, 12, 9), "test"),
]


def silver_row(job_id, salary_min=None, salary_max=None, currency=None, period=None,
               tags=(), location="Worldwide", first_seen=DAY_1, last_seen=DAY_11, **overrides):
    row = {
        "source": "remotive", "job_id": job_id, "url": None, "title": f"Job {job_id}",
        "company_name": "Acme", "company_logo_url": None, "category": "Data", "tags": list(tags),
        "job_type": "full_time", "publication_date": DAY_1, "candidate_required_location": location,
        "required_locations": [x.strip() for x in location.split(",")] if location else [],
        "salary_raw": None, "salary_min": salary_min, "salary_max": salary_max,
        "salary_currency": currency, "salary_period": period, "record_hash": "x",
        "first_seen_at": first_seen, "last_seen_at": last_seen, "last_updated_at": first_seen,
    }
    row.update(overrides)
    # O schema é DoubleType; o Spark recusa ints do Python ali.
    for col in ("salary_min", "salary_max"):
        if row[col] is not None:
            row[col] = float(row[col])
    return row


@pytest.fixture
def fx(spark):
    return spark.createDataFrame(FX, gold_jobs.FX_SCHEMA)


def build(spark, fx, rows):
    silver = spark.createDataFrame(rows, silver_jobs.SILVER_SCHEMA)
    return {r.job_id: r for r in gold_jobs.build_jobs(silver, fx).collect()}


def test_salary_is_converted_to_brl_per_month(spark, fx):
    jobs = build(spark, fx, [
        silver_row(1, 50, 75, "USD", "hour"),
        silver_row(2, 120000, 120000, "USD", "year"),
        silver_row(3, 8000, 8000, "BRL", "month"),
        silver_row(4, 5000, 5000, "GBP", "month"),   # sem cotação de GBP neste teste
        silver_row(5, 5000, 5000, "USD", None),      # período desconhecido
        silver_row(6),                               # sem salário
    ])

    # $50/h * 5 BRL * 173.33h
    assert (jobs[1].salary_min_brl_month, jobs[1].salary_max_brl_month) == (43333.33, 65000.0)
    assert jobs[2].salary_mid_brl_month == 50000.0
    assert jobs[3].salary_mid_brl_month == 8000.0
    assert jobs[3].fx_rate_date == date(2026, 12, 9)
    for job_id in (4, 5, 6):
        assert jobs[job_id].salary_mid_brl_month is None
        assert jobs[job_id].salary_band is None
    # Os valores originais são mantidos ao lado dos convertidos.
    assert (jobs[4].salary_currency, jobs[4].salary_min) == ("GBP", 5000)


@pytest.mark.parametrize("monthly, band, order", [
    (4999.99, "< 5k", 1),
    (5000, "5k-10k", 2),
    (49999.99, "30k-50k", 6),
    (50000, "50k+", 7),
])
def test_salary_band_edges(spark, fx, monthly, band, order):
    row = build(spark, fx, [silver_row(1, monthly, monthly, "BRL", "month")])[1]
    assert (row.salary_band, row.salary_band_order) == (band, order)


def test_lifetime_and_active_flag(spark, fx):
    jobs = build(spark, fx, [
        silver_row(1, first_seen=DAY_1, last_seen=DAY_11),
        silver_row(2, first_seen=DAY_1, last_seen=datetime(2026, 10, 5, 9, 0)),
    ])

    assert (jobs[1].days_online, jobs[1].is_active) == (10, True)
    assert (jobs[2].days_online, jobs[2].is_active) == (4, False)


def test_tag_demand_normalises_tags(spark, fx):
    silver = spark.createDataFrame([
        silver_row(1, 3000, 3000, "BRL", "month", tags=["Python", "spark"]),
        silver_row(2, tags=["python "]),
    ], silver_jobs.SILVER_SCHEMA)
    jobs = gold_jobs.build_jobs(silver, fx)
    tags = {r.tag: r for r in gold_jobs.build_tag_demand(jobs).collect()}

    assert set(tags) == {"python", "spark"}
    assert (tags["python"].jobs, tags["python"].jobs_with_salary) == (2, 1)
    assert tags["python"].avg_salary_mid_brl_month == 3000.0


def test_jobs_by_location_splits_regions(spark, fx):
    silver = spark.createDataFrame([
        silver_row(1, location="Americas, LATAM, Canada"),
        silver_row(2, location="LATAM"),
        silver_row(3, location=None),
    ], silver_jobs.SILVER_SCHEMA)
    rows = gold_jobs.build_jobs_by_location(gold_jobs.build_jobs(silver, fx)).collect()
    counts = {r.location: r.jobs for r in rows}

    assert counts == {"Americas": 1, "LATAM": 2, "Canada": 1, "Unspecified": 1}


def test_fx_validation_rejects_duplicates_and_bad_rates(spark):
    dup = spark.createDataFrame(FX + [FX[0]], gold_jobs.FX_SCHEMA)
    with pytest.raises(ValueError, match="duplicated"):
        gold_jobs.validate_fx_rates(dup)

    bad = spark.createDataFrame([("BRL", 0.0, date(2026, 12, 9), "test")], gold_jobs.FX_SCHEMA)
    with pytest.raises(ValueError, match="non-positive"):
        gold_jobs.validate_fx_rates(bad)


def test_seed_file_covers_every_parsed_currency(spark):
    fx = gold_jobs.read_fx_rates(spark)
    currencies = {r.currency for r in fx.collect()}
    # Manter em sincronia com as moedas detectadas por silver_jobs.parse_salary.
    assert currencies == {"USD", "BRL", "EUR", "GBP", "CAD", "AUD"}


def test_run_writes_all_tables_and_is_idempotent(spark, tmp_path, monkeypatch):
    monkeypatch.setenv("STACKRADAR_DATA_DIR", str(tmp_path))
    silver = spark.createDataFrame([
        silver_row(1, 25000, 35000, "USD", "year", tags=["python"]),
        silver_row(2, 8000, 8000, "BRL", "month", location="Brazil, LATAM"),
    ], silver_jobs.SILVER_SCHEMA)
    silver.write.format("delta").save(str(silver_jobs.silver_path("jobs")))

    first = gold_jobs.run(spark)
    second = gold_jobs.run(spark)

    assert first == second == {"jobs": 2, "salary_bands": 2, "tag_demand": 1, "jobs_by_location": 3}
