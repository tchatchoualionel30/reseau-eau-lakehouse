# Databricks notebook source
import json

dbutils.widgets.text("input_root", "")
dbutils.widgets.text("target_catalog", "")
dbutils.widgets.text("target_schema", "default")

# COMMAND ----------

input_root = dbutils.widgets.get("input_root").strip().rstrip("/")
catalog = dbutils.widgets.get("target_catalog").strip() or spark.catalog.currentCatalog()
schema = dbutils.widgets.get("target_schema").strip()


def read_table(name):
    qualified = ".".join("`" + part.replace("`", "``") + "`" for part in (catalog, schema, name))
    return spark.table(qualified)


def check(label, actual, expected):
    if actual != expected:
        raise AssertionError(f"{label} attendu {expected!r}, obtenu {actual!r}")
    print(f"OK — {label} : {actual}")


if not input_root.startswith("/Volumes/"):
    raise ValueError("Indiquer le volume qui contient expected_pipeline.json.")
expected_file = spark.read.text(f"{input_root}/expected_pipeline.json", wholetext=True).first().value
expected = json.loads(expected_file)
counts = expected["after_batch_02_replay"]

bronze = read_table("water_bronze_readings")
silver = read_table("water_silver_readings")
quarantine = read_table("water_silver_quarantine")
check("Bronze", bronze.count(), counts["bronze_readings"])
check("Identifiants Bronze distincts", bronze.select("batch_id", "source_row_id").distinct().count(),
      counts["bronze_readings"])
check("Silver", silver.count(), counts["silver_readings"])
check("Mesures après correction et rejeu",
      {row.reading_id: float(row.pressure_bar) for row in silver.collect()},
      expected["silver_pressure_bar"])
check("Ligne en quarantaine", [(r.reading_id, r.reason) for r in quarantine.collect()],
      [(expected["quarantined_reading_id"], expected["quarantine_reason"])])
check("Mesures sous le seuil fictif par secteur",
      {r.sector: r.below_2_5_bar for r in read_table("water_gold_sector_kpis").collect()},
      expected["gold_below_2_5_bar_by_sector"])
corpus = read_table("water_gold_corpus")
check("Passages publiés", corpus.count(), expected["approved_procedure_sections"])
check("Version publiée de la procédure pression",
      [r.source_id for r in corpus.where("procedure_id = 'PROC-PRESSION'").collect()],
      ["PROC-PRESSION@2"])

recent_runs = read_table("water_run_log").where("batch_id = '02'").orderBy("started_at_utc", ascending=False).take(2)
check("Deux exécutions du lot 02", len(recent_runs), 2)
for execution in recent_runs:
    check(f"Compteurs du lot 02 ({execution.run_id})",
          (execution.bronze_rows, execution.silver_rows, execution.quarantine_rows),
          (counts["bronze_readings"], counts["silver_readings"], counts["quarantined_readings"]))
