# Databricks notebook source
import json
import re
from datetime import datetime, timezone
from time import perf_counter
from uuid import uuid4

from pyspark.sql import Window, functions as F

dbutils.widgets.text("input_root", "")
dbutils.widgets.text("batch_id", "01")
dbutils.widgets.text("target_catalog", "")
dbutils.widgets.text("target_schema", "default")

# COMMAND ----------

input_root = dbutils.widgets.get("input_root").strip().rstrip("/")
batch_id = dbutils.widgets.get("batch_id").strip()
catalog = dbutils.widgets.get("target_catalog").strip() or spark.catalog.currentCatalog()
schema = dbutils.widgets.get("target_schema").strip()

if not input_root.startswith(("/Volumes/", "abfss://")):
    raise ValueError("Renseigner input_root avec le chemin du volume ou du dossier ADLS autorisé.")
if not re.fullmatch(r"[0-9]{2}", batch_id) or not schema:
    raise ValueError("Renseigner un batch_id à deux chiffres et un schéma cible.")


def table(name):
    return ".".join("`" + part.replace("`", "``") + "`" for part in (catalog, schema, name))


def ensure_delta(name, frame):
    frame.limit(0).write.format("delta").mode("ignore").saveAsTable(table(name))


started_at = datetime.now(timezone.utc).isoformat()
started = perf_counter()
spark.conf.set("spark.sql.session.timeZone", "UTC")

# COMMAND ----------

# Bronze preserves separate source rows even when their business fields match.
readings_path = f"{input_root}/releves_lot_{batch_id}.csv"
reading_columns = (
    "source_row_id", "reading_id", "sector", "observed_at", "updated_at", "pressure_bar"
)
reading_schema = ", ".join(f"{column} STRING" for column in reading_columns)
procedure_path = f"{input_root}/procedures_fictives.jsonl"

incoming = (
    spark.read.schema(reading_schema)
    .option("header", True)
    .option("enforceSchema", False)
    .option("mode", "FAILFAST")
    .csv(readings_path)
    .withColumn("batch_id", F.lit(batch_id))
    .withColumn("source_path", F.lit(readings_path))
    .withColumn("row_hash", F.sha2(F.to_json(F.struct(*reading_columns)), 256))
)
if not incoming.take(1):
    raise ValueError("Le lot ne contient aucune ligne à ingérer.")
if incoming.filter(F.col("source_row_id").isNull()).take(1):
    raise ValueError("Le lot contient une ligne sans identifiant source.")
if incoming.groupBy("source_row_id").count().filter(F.col("count") > 1).take(1):
    raise ValueError("Les identifiants source doivent être uniques dans le lot.")

ensure_delta("water_bronze_readings", incoming)
incoming.createOrReplaceTempView("water_incoming")

previous_rows = spark.table(table("water_bronze_readings")).filter(F.col("batch_id") == batch_id)
# A replay uses the same immutable snapshot, including its row identifiers.
comparison = previous_rows.alias("previous").join(incoming.alias("new"), "source_row_id", "full")
has_differences = comparison.filter(~F.col("previous.row_hash").eqNullSafe(F.col("new.row_hash")))
if previous_rows.take(1) and has_differences.take(1):
    raise ValueError("Le contenu de ce lot a changé. Attribuer un nouvel identifiant au lot corrigé.")

spark.sql(f"""
    MERGE INTO {table('water_bronze_readings')} AS target
    USING water_incoming AS source
    ON target.batch_id = source.batch_id AND target.source_row_id = source.source_row_id
    WHEN NOT MATCHED THEN INSERT *
""")

raw_procedures = spark.read.text(procedure_path).select(
    F.col("value").alias("raw_json"), F.lit(procedure_path).alias("source_path")
)

# COMMAND ----------

# Silver types the readings and persists the reason for every rejected row.
batch_rows = spark.table(table("water_bronze_readings")).filter(F.col("batch_id") == batch_id)
typed = batch_rows.select(
    "batch_id", "source_row_id", "source_path", "row_hash",
    F.upper(F.trim("reading_id")).alias("reading_id"),
    F.upper(F.trim("sector")).alias("sector"),
    F.expr("try_cast(observed_at AS TIMESTAMP)").alias("observed_at"),
    F.expr("try_cast(updated_at AS TIMESTAMP)").alias("updated_at"),
    F.expr("try_cast(pressure_bar AS DECIMAL(8,3))").alias("pressure_bar"),
).withColumn(
    "reason",
    F.when(F.col("reading_id").isNull() | (F.col("reading_id") == ""), "INVALID_READING_ID")
    .when(F.col("sector").isNull() | (F.col("sector") == ""), "INVALID_SECTOR")
    .when(F.col("observed_at").isNull() | F.col("updated_at").isNull(), "INVALID_TIMESTAMP")
    .when(F.col("updated_at") < F.col("observed_at"), "UPDATED_BEFORE_OBSERVATION")
    .when(F.col("pressure_bar").isNull(), "INVALID_PRESSURE")
    .when(F.col("pressure_bar") < 0, "PRESSURE_OUT_OF_RANGE"),
)
rejects = typed.filter(F.col("reason").isNotNull()).select(
    "batch_id", "source_row_id", "reading_id", "reason"
).join(batch_rows.select("source_row_id", "source_path", "pressure_bar"), "source_row_id")
ensure_delta("water_silver_quarantine", rejects)
rejects.createOrReplaceTempView("water_rejects")
spark.sql(f"""
    MERGE INTO {table('water_silver_quarantine')} AS target
    USING water_rejects AS source
    ON target.batch_id = source.batch_id AND target.source_row_id = source.source_row_id
    WHEN NOT MATCHED THEN INSERT *
""")

by_reading = Window.partitionBy("reading_id").orderBy(F.desc("updated_at"), F.asc("source_row_id"))
candidates = (
    typed.filter(F.col("reason").isNull())
    .withColumn("row_rank", F.row_number().over(by_reading))
    .filter(F.col("row_rank") == 1)
    .drop("row_rank", "reason")
)
ensure_delta("water_silver_readings", candidates)
candidates.createOrReplaceTempView("water_candidates")
spark.sql(f"""
    MERGE INTO {table('water_silver_readings')} AS target
    USING water_candidates AS source
    ON target.reading_id = source.reading_id
    WHEN MATCHED AND source.updated_at > target.updated_at THEN UPDATE SET *
    WHEN NOT MATCHED THEN INSERT *
""")

procedure_schema = "procedure_id STRING, version INT, status STRING, section STRING, text STRING"
procedure_versions = raw_procedures.select(
    F.from_json("raw_json", procedure_schema, {"mode": "FAILFAST"}).alias("procedure"),
    "source_path",
).select("procedure.*", "source_path")
if procedure_versions.filter(
    F.col("procedure_id").isNull() | F.col("version").isNull()
    | F.col("text").isNull() | (F.trim("text") == "")
    | F.col("section").isNull() | F.col("status").isNull()
    | ~F.col("status").isin("approved", "archived")
).take(1):
    raise ValueError("Le corpus comporte une procédure incomplète ou un statut non reconnu.")
if procedure_versions.groupBy("procedure_id", "version").count().filter(F.col("count") > 1).take(1):
    raise ValueError("Chaque version de procédure doit être unique dans le corpus.")

raw_procedures.write.format("delta").mode("overwrite").saveAsTable(table("water_bronze_procedures"))
procedure_versions.write.format("delta").mode("overwrite").saveAsTable(table("water_silver_procedures"))

# COMMAND ----------

# One SQL product for analysis and one governed corpus for retrieval.
sector_kpis = spark.sql(f"""
    SELECT sector, COUNT(*) AS reading_count,
           SUM(CASE WHEN pressure_bar < 2.5 THEN 1 ELSE 0 END) AS below_2_5_bar
    FROM {table('water_silver_readings')}
    GROUP BY sector
""")
sector_kpis.write.format("delta").mode("overwrite").saveAsTable(table("water_gold_sector_kpis"))

by_procedure = Window.partitionBy("procedure_id").orderBy(F.desc("version"))
corpus = (
    procedure_versions.withColumn("version_rank", F.row_number().over(by_procedure))
    .filter((F.col("version_rank") == 1) & (F.col("status") == "approved"))
    .select(
        F.concat_ws("@", "procedure_id", F.col("version").cast("string")).alias("source_id"),
        "procedure_id", "version", "section", "text", "source_path",
    )
)
corpus.write.format("delta").mode("overwrite").saveAsTable(table("water_gold_corpus"))

received = batch_rows.count()
rejected = rejects.count()
selected = candidates.count()
metrics = {
    "run_id": uuid4().hex,
    "batch_id": batch_id,
    "started_at_utc": started_at,
    "input_rows": received,
    "rejected_rows": rejected,
    "rows_removed_before_merge": received - rejected - selected,
    "bronze_rows": spark.table(table("water_bronze_readings")).count(),
    "silver_rows": spark.table(table("water_silver_readings")).count(),
    "quarantine_rows": spark.table(table("water_silver_quarantine")).count(),
    "eligible_passages": spark.table(table("water_gold_corpus")).count(),
    "duration_seconds": round(perf_counter() - started, 3),
}
spark.createDataFrame([metrics]).write.format("delta").mode("append").saveAsTable(table("water_run_log"))
print(json.dumps(metrics, indent=2))
display(spark.table(table("water_gold_sector_kpis")).orderBy("sector"))
