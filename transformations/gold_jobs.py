import argparse
import logging

from pyspark.sql import functions as F

from functions.config import gold_path, seed_path, silver_path
from functions.spark import get_spark

logger = logging.getLogger(__name__)

# A referência é BRL mensal (a forma usual de informar salários no Brasil).
# Vagas remotas seguem semana de 40h: 40 * 52 / 12 ≈ 173,33 horas por mês.
HOURS_PER_MONTH = 40 * 52 / 12
TO_MONTHLY = {"hour": HOURS_PER_MONTH, "month": 1.0, "year": 1 / 12}

# (limite superior exclusivo em BRL/mês, rótulo). A última faixa não tem limite superior.
SALARY_BANDS = [
    (5000, "< 5k"),
    (10000, "5k-10k"),
    (15000, "10k-15k"),
    (20000, "15k-20k"),
    (30000, "20k-30k"),
    (50000, "30k-50k"),
    (None, "50k+"),
]

FX_SCHEMA = "currency string, rate_to_brl double, rate_date date, source string"


def read_silver(spark):
    return spark.read.format("delta").load(str(silver_path("jobs")))


def read_fx_rates(spark, path=None):
    fx = spark.read.csv(str(path or seed_path("fx_rates.csv")), header=True, schema=FX_SCHEMA)
    validate_fx_rates(fx)
    return fx


def validate_fx_rates(fx):
    # Uma moeda duplicada multiplicaria as linhas de vagas no join.
    stats = fx.agg(
        F.count("*").alias("rows"),
        F.countDistinct("currency").alias("currencies"),
        F.sum((F.col("rate_to_brl").isNull() | (F.col("rate_to_brl") <= 0)).cast("int")).alias("bad_rates"),
    ).first()
    errors = []
    if stats["currencies"] != stats["rows"]:
        errors.append("duplicated or null currency")
    if stats["bad_rates"]:
        errors.append(f"{stats['bad_rates']} null or non-positive rate_to_brl")
    if errors:
        raise ValueError("FX rates validation failed: " + "; ".join(errors))


def to_monthly(amount, period):
    factor = None
    for name, value in TO_MONTHLY.items():
        factor = F.when(period == name, value) if factor is None else factor.when(period == name, value)
    return amount * factor


def salary_band(amount):
    label = order = None
    for i, (upper, name) in enumerate(SALARY_BANDS, start=1):
        cond = amount < upper if upper is not None else amount.isNotNull()
        label = F.when(cond, name) if label is None else label.when(cond, name)
        order = F.when(cond, i) if order is None else order.when(cond, i)
    return label, order


def build_jobs(silver, fx):
    fx = fx.select(
        F.col("currency").alias("salary_currency"),
        F.col("rate_to_brl").alias("fx_rate_to_brl"),
        F.col("rate_date").alias("fx_rate_date"),
    )
    latest_run = silver.agg(F.max("last_seen_at").alias("_latest_run"))
    jobs = silver.join(F.broadcast(fx), "salary_currency", "left").crossJoin(latest_run)

    def brl_month(col):
        return F.round(to_monthly(F.col(col) * F.col("fx_rate_to_brl"), F.col("salary_period")), 2)

    jobs = jobs.withColumns({
        "salary_min_brl_month": brl_month("salary_min"),
        "salary_max_brl_month": brl_month("salary_max"),
    }).withColumn(
        "salary_mid_brl_month", F.round((F.col("salary_min_brl_month") + F.col("salary_max_brl_month")) / 2, 2)
    )
    band, band_order = salary_band(F.col("salary_mid_brl_month"))

    return jobs.select(
        "source", "job_id", "title", "company_name", "category", "job_type", "tags",
        "candidate_required_location", "required_locations", "publication_date",
        "salary_raw", "salary_currency", "salary_period", "salary_min", "salary_max",
        "fx_rate_to_brl", "fx_rate_date",
        "salary_min_brl_month", "salary_max_brl_month", "salary_mid_brl_month",
        band.alias("salary_band"),
        band_order.alias("salary_band_order"),
        "first_seen_at", "last_seen_at",
        F.datediff("last_seen_at", "first_seen_at").alias("days_online"),
        # Ativa = presente na coleta mais recente que alterou a tabela silver.
        (F.col("last_seen_at") == F.col("_latest_run")).alias("is_active"),
    )


def build_salary_bands(jobs):
    return (
        jobs.filter(F.col("salary_band").isNotNull())
        .groupBy("salary_band", "salary_band_order", "category", "job_type")
        .agg(
            F.count("*").alias("jobs"),
            F.round(F.avg("salary_mid_brl_month"), 2).alias("avg_salary_mid_brl_month"),
            F.min("salary_min_brl_month").alias("min_salary_brl_month"),
            F.max("salary_max_brl_month").alias("max_salary_brl_month"),
        )
    )


def build_tag_demand(jobs):
    return (
        jobs.select(F.explode("tags").alias("tag"), "is_active", "salary_mid_brl_month")
        .withColumn("tag", F.lower(F.trim("tag")))
        .filter(F.col("tag") != "")
        .groupBy("tag")
        .agg(
            F.count("*").alias("jobs"),
            F.sum(F.col("is_active").cast("int")).alias("active_jobs"),
            F.count("salary_mid_brl_month").alias("jobs_with_salary"),
            F.round(F.avg("salary_mid_brl_month"), 2).alias("avg_salary_mid_brl_month"),
        )
    )


def build_jobs_by_location(jobs):
    # Uma vaga com ["Americas", "LATAM"] conta uma vez em cada região; sem localização -> "Unspecified".
    locations = F.when(F.size("required_locations") > 0, F.col("required_locations")).otherwise(
        F.array(F.lit("Unspecified"))
    )
    return (
        jobs.select(F.explode(locations).alias("location"), "category", "job_type", "is_active")
        .groupBy("location", "category", "job_type")
        .agg(
            F.count("*").alias("jobs"),
            F.sum(F.col("is_active").cast("int")).alias("active_jobs"),
        )
    )


def write_gold(df, table):
    # A gold é recalculada inteira a partir da silver a cada execução, então o overwrite a mantém idempotente.
    (
        df.write.format("delta").mode("overwrite")
        .option("overwriteSchema", "true")
        .save(str(gold_path(table)))
    )


def run(spark, fx_path=None):
    jobs = build_jobs(read_silver(spark), read_fx_rates(spark, fx_path)).cache()
    tables = {
        "jobs": jobs,
        "salary_bands": build_salary_bands(jobs),
        "tag_demand": build_tag_demand(jobs),
        "jobs_by_location": build_jobs_by_location(jobs),
    }
    counts = {}
    for name, df in tables.items():
        write_gold(df, name)
        counts[name] = spark.read.format("delta").load(str(gold_path(name))).count()
        logger.info("Wrote %d rows to %s", counts[name], gold_path(name))
    jobs.unpersist()
    return counts


def main(argv=None):
    parser = argparse.ArgumentParser(description="Build gold tables from silver.jobs.")
    parser.parse_args(argv)

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    spark = get_spark("gold_jobs")
    try:
        run(spark)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
