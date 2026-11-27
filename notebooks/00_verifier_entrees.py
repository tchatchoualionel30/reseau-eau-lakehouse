# Databricks notebook source
# Indiquer le chemin du volume contenant les trois fichiers du dossier data.
dbutils.widgets.text("input_root", "", "Chemin du volume Unity Catalog")

# COMMAND ----------

input_root = dbutils.widgets.get("input_root").strip().rstrip("/")

if not input_root.startswith("/Volumes/"):
    raise ValueError("Indiquer un chemin /Volumes/<catalogue>/<schema>/<volume>.")

expected_inputs = (
    ("releves_lot_01.csv", "csv", 4),
    ("releves_lot_02.csv", "csv", 5),
    ("procedures_fictives.jsonl", "json", 6),
)

for file_name, file_format, expected_count in expected_inputs:
    reader = spark.read.format(file_format)
    if file_format == "csv":
        reader = reader.option("header", "true")
    row_count = reader.load(f"{input_root}/{file_name}").count()
    if row_count != expected_count:
        raise ValueError(f"{file_name} contient {row_count} lignes au lieu de {expected_count}.")
    print(f"{file_name} — {row_count} lignes")
