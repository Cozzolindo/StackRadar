from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession


def get_spark(app_name="stackradar", master="local[*]", extra_conf=None):
    builder = (
        SparkSession.builder.appName(app_name)
        .master(master)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        # Grava e interpreta timestamps em UTC; offsets presentes nos dados continuam sendo respeitados.
        .config("spark.sql.session.timeZone", "UTC")
    )
    for key, value in (extra_conf or {}).items():
        builder = builder.config(key, value)
    return configure_spark_with_delta_pip(builder).getOrCreate()
