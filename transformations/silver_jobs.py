import argparse
import logging

from delta.tables import DeltaTable
from pyspark.sql import Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

from functions.config import bronze_path, silver_path
from functions.spark import get_spark

logger = logging.getLogger(__name__)

SOURCE = "remotive"
TABLE = "jobs"

JOB_SCHEMA = T.StructType([
    T.StructField("id", T.LongType()),
    T.StructField("url", T.StringType()),
    T.StructField("title", T.StringType()),
    T.StructField("company_name", T.StringType()),
    T.StructField("company_logo", T.StringType()),
    T.StructField("company_logo_url", T.StringType()),
    T.StructField("category", T.StringType()),
    T.StructField("tags", T.ArrayType(T.StringType())),
    T.StructField("job_type", T.StringType()),
    T.StructField("publication_date", T.StringType()),
    T.StructField("candidate_required_location", T.StringType()),
    T.StructField("salary", T.StringType()),
    T.StructField("description", T.StringType()),
])

BRONZE_SCHEMA = T.StructType([
    T.StructField("_metadata", T.StructType([
        T.StructField("source", T.StringType()),
        T.StructField("endpoint", T.StringType()),
        T.StructField("ingested_at", T.StringType()),
        T.StructField("http_status", T.LongType()),
        T.StructField("record_count", T.LongType()),
        T.StructField("payload_hash", T.StringType()),
    ])),
    T.StructField("payload", T.StructType([
        T.StructField("jobs", T.ArrayType(JOB_SCHEMA)),
    ])),
])

KEY_COLUMNS = ["source", "job_id"]

BUSINESS_COLUMNS = [
    "url", "title", "company_name", "company_logo_url", "category", "tags", "job_type",
    "publication_date", "candidate_required_location", "required_locations", "salary_raw",
    "salary_min", "salary_max", "salary_currency", "salary_period",
]

SILVER_SCHEMA = T.StructType([
    T.StructField("source", T.StringType(), nullable=False),
    T.StructField("job_id", T.LongType(), nullable=False),
    T.StructField("url", T.StringType()),
    T.StructField("title", T.StringType()),
    T.StructField("company_name", T.StringType()),
    T.StructField("company_logo_url", T.StringType()),
    T.StructField("category", T.StringType()),
    T.StructField("tags", T.ArrayType(T.StringType())),
    T.StructField("job_type", T.StringType()),
    T.StructField("publication_date", T.TimestampType()),
    T.StructField("candidate_required_location", T.StringType()),
    T.StructField("required_locations", T.ArrayType(T.StringType())),
    T.StructField("salary_raw", T.StringType()),
    T.StructField("salary_min", T.DoubleType()),
    T.StructField("salary_max", T.DoubleType()),
    T.StructField("salary_currency", T.StringType()),
    T.StructField("salary_period", T.StringType()),
    # T.StructField("description_html", T.StringType()),
    # T.StructField("description_text", T.StringType()),
    T.StructField("record_hash", T.StringType()),
    T.StructField("first_seen_at", T.TimestampType()),
    T.StructField("last_seen_at", T.TimestampType()),
    T.StructField("last_updated_at", T.TimestampType()),
])

# Um valor como "35", "3.5", "57k" ou "8mil" (após normalizar: minúsculas, sem espaços, "." como separador decimal).
# A alternativa vazia garante que o grupo 2 sempre case, mantendo alinhados os dois arrays do extract_all.
SALARY_AMOUNT = r"(\d+(?:\.\d+)?)(k|mil|)"

HTML_ENTITIES = {"&nbsp;": " ", "&amp;": "&", "&lt;": "<", "&gt;": ">", "&quot;": '"', "&#39;": "'"}


def read_bronze(spark, ingestion_date=None):
    root = bronze_path(SOURCE)
    path = root/f"ingestion_date={ingestion_date}" if ingestion_date else root
    return (
        spark.read.schema(BRONZE_SCHEMA)
        .option("multiLine", True)
        .option("basePath", str(root))
        # Ignora arquivos *.tmp que sobraram de uma gravação interrompida.
        .option("pathGlobFilter", "*.json")
        .json(str(path))
    )


def split_list(col):
    # "Americas, LATAM,  Canada" -> ["Americas", "LATAM", "Canada"]; nulo ou vazio -> [].
    items = F.transform(F.split(F.coalesce(col, F.lit("")), ","), lambda x: F.trim(x))
    return F.array_distinct(F.filter(items, lambda x: x != ""))


def clean_text(col):
    return F.nullif(F.trim(col), F.lit(""))


def html_to_text(col):
    text = F.regexp_replace(col, r"<[^>]+>", " ")
    for entity, char in HTML_ENTITIES.items():
        text = F.regexp_replace(text, entity, char)
    return clean_text(F.regexp_replace(text, r"\s+", " "))


def parse_salary(raw):
    """Separa o salário em texto livre ("$35,3k- $52k", "$14 - $20/hour", "R$ 8.000,00/mês") em colunas tipadas.

    Entende períodos em inglês e português. Os espaços são removidos antes da busca,
    por isso os padrões em português são explícitos ("/ano", "porano"), evitando casar com "plano".

    Os valores ficam no período e na moeda anunciados; a conversão fica para a gold.
    Todas as colunas ficam nulas quando o texto não tem valor.
    """
    text = F.regexp_replace(F.lower(F.regexp_replace(raw, r"\s+", "")), "[–—]", "-")
    # "100,000" / "100.000" são separadores de milhar; no "35,3k" que sobra, a vírgula é decimal.
    numeric = F.regexp_replace(text, r"(\d)[,.](\d{3})(?!\d)", "$1$2")
    numeric = F.regexp_replace(numeric, r"(\d),(\d)", "$1.$2")

    amounts = F.zip_with(
        F.regexp_extract_all(numeric, F.lit(SALARY_AMOUNT), 1),
        F.regexp_extract_all(numeric, F.lit(SALARY_AMOUNT), 2),
        lambda n, k: n.cast("double") * F.when(k.isin("k", "mil"), 1000).otherwise(1),
    )
    first = F.try_element_at(amounts, F.lit(1))
    second = F.coalesce(F.try_element_at(amounts, F.lit(2)), first)
    # "$20-35k": o "k" do limite superior vale também para o inferior.
    first = F.when((first < 1000) & (second >= 1000) & (first * 1000 <= second), first * 1000).otherwise(first)

    period = (
        F.when(text.rlike(r"hour|/hr|/h\b|/hora|porhora"), "hour")
        .when(text.rlike(r"month|/mo\b|/m[eê]s|porm[eê]s|aom[eê]s|mensal"), "month")
        .when(text.rlike(r"year|annual|/yr\b|/ano|porano|aoano|anual"), "year")
        # Sem período escrito: só um valor de cinco dígitos é seguramente um salário anual.
        .when(second >= 10000, "year")
    )
    currency = (
        F.when(text.rlike(r"€|eur"), "EUR")
        .when(text.rlike(r"£|gbp"), "GBP")
        .when(text.rlike(r"cad|c\$"), "CAD")
        .when(text.rlike(r"aud|a\$"), "AUD")
        # Precisa vir antes do USD: "R$" também contém "$".
        .when(text.rlike(r"r\$|brl|reais"), "BRL")
        .when(text.rlike(r"\$|usd"), "USD")
    )

    def if_amount(col):
        return F.when(first.isNotNull(), col)

    return [
        F.least(first, second).alias("salary_min"),
        F.greatest(first, second).alias("salary_max"),
        if_amount(currency).alias("salary_currency"),
        if_amount(period).alias("salary_period"),
    ]


def transform(bronze_df):
    jobs = bronze_df.select(
        F.col("_metadata.source").alias("source"),
        F.col("_metadata.ingested_at").cast("timestamp").alias("ingested_at"),
        F.explode("payload.jobs").alias("job"),
    )

    silver = jobs.select(
        "source",
        F.col("job.id").alias("job_id"),
        clean_text(F.col("job.url")).alias("url"),
        clean_text(F.col("job.title")).alias("title"),
        clean_text(F.col("job.company_name")).alias("company_name"),
        clean_text(F.coalesce(F.col("job.company_logo_url"), F.col("job.company_logo"))).alias("company_logo_url"),
        clean_text(F.col("job.category")).alias("category"),
        F.transform(F.coalesce(F.col("job.tags"), F.array()), lambda t: F.trim(t)).alias("tags"),
        clean_text(F.col("job.job_type")).alias("job_type"),
        F.to_timestamp(F.col("job.publication_date")).alias("publication_date"),
        clean_text(F.col("job.candidate_required_location")).alias("candidate_required_location"),
        split_list(F.col("job.candidate_required_location")).alias("required_locations"),
        clean_text(F.col("job.salary")).alias("salary_raw"),
        *parse_salary(F.col("job.salary")),
        #F.col("job.description").alias("description_html"),
        #html_to_text(F.col("job.description")).alias("description_text"),
        "ingested_at",
    ).withColumn(
        "record_hash", F.sha2(F.to_json(F.struct(*BUSINESS_COLUMNS)), 256)
    )

    # A mesma vaga aparece em todo snapshot diário; mantém a mais recente de cada lote.
    # Antes de descartar as outras, calcula a janela usando todos os snapshots do lote: num rebuild
    # completo a bronze inteira é um lote só, e a linha mais recente sozinha perderia o first_seen_at.
    per_job = Window.partitionBy(*KEY_COLUMNS)
    latest_first = per_job.orderBy(F.col("ingested_at").desc())
    ingested, record_hash = F.col("ingested_at"), F.col("record_hash")
    return (
        silver.withColumn("_rn", F.row_number().over(latest_first))
        .withColumn("_latest_hash", F.first("record_hash").over(latest_first))
        # Última coleta com conteúdo diferente do atual (nula se nunca mudou dentro do lote).
        .withColumn("_last_other", F.max(F.when(record_hash != F.col("_latest_hash"), ingested)).over(per_job))
        .withColumn("first_seen_at", F.min(ingested).over(per_job))
        .withColumn("last_seen_at", F.max(ingested).over(per_job))
        # Quando o conteúdo atual apareceu pela última vez seguida: em A -> B -> A vale a volta do A, não o 1º A.
        .withColumn("last_updated_at", F.min(F.when(
            (record_hash == F.col("_latest_hash"))
            & (F.col("_last_other").isNull() | (ingested > F.col("_last_other"))),
            ingested,
        )).over(per_job))
        .filter("_rn = 1")
        .drop("_rn", "_latest_hash", "_last_other", "ingested_at")
    )


def validate(df):
    stats = df.agg(
        F.count("*").alias("rows"),
        F.sum(F.col("job_id").isNull().cast("int")).alias("null_job_id"),
        F.sum(F.col("title").isNull().cast("int")).alias("null_title"),
        F.countDistinct(*KEY_COLUMNS).alias("distinct_keys"),
    ).first()

    errors = []
    if stats["null_job_id"]:
        errors.append(f"{stats['null_job_id']} rows with null job_id")
    if stats["null_title"]:
        errors.append(f"{stats['null_title']} rows with null title")
    # countDistinct ignora nulos, então só compara quando as chaves estão completas.
    if not stats["null_job_id"] and stats["distinct_keys"] != stats["rows"]:
        errors.append(f"{stats['rows'] - stats['distinct_keys']} duplicate (source, job_id) rows")
    if errors:
        raise ValueError("Silver jobs validation failed: " + "; ".join(errors))
    return stats["rows"]


def add_missing_columns(spark, path):
    # Tabelas criadas antes de uma coluna entrar no SILVER_SCHEMA a recebem aqui (nula nas linhas antigas).
    # As linhas antigas são preenchidas no próximo reprocessamento completo, pois a coluna nova muda o record_hash.
    existing = set(DeltaTable.forPath(spark, path).toDF().columns)
    missing = [f for f in SILVER_SCHEMA.fields if f.name not in existing]
    if missing:
        columns = ", ".join(f"{f.name} {f.dataType.simpleString()}" for f in missing)
        spark.sql(f"ALTER TABLE delta.`{path}` ADD COLUMNS ({columns})")
        logger.info("Added columns to %s: %s", path, columns)


def upsert_silver(spark, df):
    path = str(silver_path(TABLE))
    DeltaTable.createIfNotExists(spark).location(path).addColumns(SILVER_SCHEMA).execute()
    add_missing_columns(spark, path)
    # Carrega depois de qualquer ALTER: um DeltaTable mantém o schema com que foi aberto.
    target = DeltaTable.forPath(spark, path)

    first_seen = "least(t.first_seen_at, s.first_seen_at)"
    last_seen = "greatest(t.last_seen_at, s.last_seen_at)"
    changed_values = {c: f"s.{c}" for c in BUSINESS_COLUMNS + ["record_hash"]}

    (
        target.alias("t")
        .merge(df.alias("s"), " AND ".join(f"t.{c} = s.{c}" for c in KEY_COLUMNS))
        # Conteúdo mudou: assume os valores novos, a menos que este lote seja mais antigo que o já gravado.
        .whenMatchedUpdate(
            condition="t.record_hash <> s.record_hash AND s.last_seen_at >= t.last_updated_at",
            set={**changed_values, "last_updated_at": "s.last_updated_at",
                 "first_seen_at": first_seen, "last_seen_at": last_seen},
        )
        # Mesmo conteúdo (ou backfill mais antigo): só amplia a janela em que a vaga foi vista. Não faz nada em reexecuções.
        .whenMatchedUpdate(
            condition="s.last_seen_at > t.last_seen_at OR s.first_seen_at < t.first_seen_at",
            set={"first_seen_at": first_seen, "last_seen_at": last_seen},
        )
        .whenNotMatchedInsert(values={
            **{c: f"s.{c}" for c in KEY_COLUMNS},
            **changed_values,
            "first_seen_at": "s.first_seen_at",
            "last_seen_at": "s.last_seen_at",
            "last_updated_at": "s.last_updated_at",
        })
        .execute()
    )


def run(spark, ingestion_date=None):
    df = transform(read_bronze(spark, ingestion_date)).cache()
    rows = validate(df)
    upsert_silver(spark, df)
    df.unpersist()
    logger.info("Merged %d jobs into %s", rows, silver_path(TABLE))
    return rows


def main(argv=None):
    parser = argparse.ArgumentParser(description="Build silver.jobs from bronze Remotive snapshots.")
    parser.add_argument("--date", help="ingestion_date partition to process (YYYY-MM-DD); default: all")
    args = parser.parse_args(argv)

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    spark = get_spark("silver_jobs")
    try:
        run(spark, args.date)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
