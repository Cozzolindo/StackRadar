"""Rotina principal: bronze -> silver -> gold numa única sessão Spark.

    python -m pipeline                 # coleta, transforma e monta a gold
    python -m pipeline --show          # o mesmo e, depois, imprime todas as tabelas geradas
    python -m pipeline --skip-extract  # refaz silver e gold a partir da bronze em disco
    python -m pipeline --step silver   # roda uma camada só (extract | silver | gold): usado pelo Airflow

O cron (e, depois, cada task do Airflow) chama este código; o notebook também só o chama.
"""
import argparse
import logging

from pyspark.sql import functions as F

from functions.config import gold_path, silver_path
from functions.spark import get_spark
from ingestion import extract_remote
from transformations import gold_jobs, silver_jobs

logger = logging.getLogger(__name__)

GOLD_TABLES = ["jobs", "salary_bands", "tag_demand", "jobs_by_location"]
LAYERS = ("bronze", "silver", "gold")
STEPS = ("extract", "silver", "gold")


def run(spark, skip_extract=False):
    if skip_extract:
        logger.info("Bronze: skipped, using files already on disk")
    else:
        extract_remote.extract_jobs()
    silver_rows = silver_jobs.run(spark)
    gold_counts = gold_jobs.run(spark)
    counts = {"silver.jobs": silver_rows, **{f"gold.{name}": rows for name, rows in gold_counts.items()}}
    logger.info("Pipeline finished: %s", counts)
    return counts


def run_step(step, spark=None):
    """Roda uma única camada. Cada task do DAG do Airflow chama um step, assim uma falha
    aponta exatamente a camada que quebrou e um retry não repete as que já deram certo."""
    if step == "extract":
        # Bronze só chama a API e grava JSON: não precisa de Spark.
        extract_remote.extract_jobs()
        counts = {}
    elif step == "silver":
        counts = {"silver.jobs": silver_jobs.run(spark)}
    elif step == "gold":
        counts = {f"gold.{name}": rows for name, rows in gold_jobs.run(spark).items()}
    else:
        raise ValueError(f"unknown step: {step!r} (expected one of {STEPS})")
    logger.info("Step %s finished: %s", step, counts)
    return counts


def _show(title, df, n, truncate):
    print(f"\n=== {title} ({df.count()} linhas) ===")
    df.show(n, truncate=truncate)


def show_bronze(spark, n=20, truncate=40):
    bronze = silver_jobs.read_bronze(spark)
    _show("bronze.remotive: coletas", bronze.select("ingestion_date", "_metadata.*").orderBy("ingested_at"), n, truncate)
    jobs = bronze.select("ingestion_date", "_metadata.ingested_at", F.explode("payload.jobs").alias("job"))
    _show(
        "bronze.remotive: vagas (todas as coletas)",
        jobs.select("ingestion_date", "ingested_at", "job.id", "job.title", "job.company_name", "job.salary"),
        n, truncate,
    )


def show_silver(spark, n=20, truncate=40):
    silver = spark.read.format("delta").load(str(silver_path("jobs")))
    _show("silver.jobs", silver.orderBy("job_id"), n, truncate)


def show_gold(spark, n=20, truncate=40):
    order = {
        "jobs": [F.col("salary_band_order").asc_nulls_last(), "job_id"],
        "salary_bands": ["salary_band_order", F.col("jobs").desc()],
        "tag_demand": [F.col("jobs").desc(), "tag"],
        "jobs_by_location": [F.col("jobs").desc(), "location"],
    }
    for name in GOLD_TABLES:
        df = spark.read.format("delta").load(str(gold_path(name)))
        _show(f"gold.{name}", df.orderBy(*order[name]), n, truncate)


def show_tables(spark, layers=LAYERS, n=20, truncate=40):
    shows = {"bronze": show_bronze, "silver": show_silver, "gold": show_gold}
    for layer in layers:
        shows[layer](spark, n, truncate)


def main(argv=None):
    parser = argparse.ArgumentParser(description="Run bronze -> silver -> gold.")
    parser.add_argument("--skip-extract", action="store_true", help="do not call the API; reuse bronze files")
    parser.add_argument("--show", action="store_true", help="print the output tables of every layer")
    parser.add_argument("--step", choices=STEPS, help="run a single layer (one Airflow task each)")
    args = parser.parse_args(argv)
    if args.step and (args.skip_extract or args.show):
        parser.error("--step cannot be combined with --skip-extract or --show")

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    if args.step == "extract":
        run_step("extract")
        return

    spark = get_spark(f"pipeline-{args.step}" if args.step else "pipeline")
    try:
        if args.step:
            run_step(args.step, spark)
        else:
            run(spark, skip_extract=args.skip_extract)
            if args.show:
                show_tables(spark)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
