"""BRONZE: raw job files -> Delta, with Auto Loader.

*** REFERENCE TABLE: this one is done for you. ***
Use it as the pattern for every table you write in 02_silver.py and 03_gold.py:
a decorated function, a fully qualified name from t(schema, table), a comment,
and a return value that is a DataFrame.

Auto Loader (format "cloudFiles") watches the landing volume and only reads files
it has not seen before. Inside a pipeline you don't manage checkpoints or the
schema location yourself; the pipeline does that for you.

Teaching points:
  * cloudFiles.inferColumnTypes = false  -> every column lands as a STRING. Bronze
    stays faithful to the source; typing happens in silver where bad values can be
    caught by expectations instead of breaking ingestion.
  * schemaEvolutionMode = addNewColumns  -> when a file brings a new column
    (try data/chaos/chaos_02_schema_drift.jsonl), the update stops once, the
    pipeline retries, and the new column is added to the table.
  * _rescued_data                         -> values that don't fit the schema are
    kept here instead of being lost.
  * _metadata.file_path                   -> lineage back to the exact file.
"""
# Make `utilities/` importable even if the pipeline's root folder isn't set to
# this repo's pipeline/ folder (the usual cause of "No module named 'utilities'").
import os, sys
for _d in [os.path.dirname(os.path.abspath(globals().get("__file__", os.getcwd()))), os.getcwd()]:
    for _cand in (_d, os.path.dirname(_d)):
        if os.path.isdir(os.path.join(_cand, "utilities")) and _cand not in sys.path:
            sys.path.insert(0, _cand)

from pyspark import pipelines as dp
from pyspark.sql import functions as F

from utilities.config import LANDING_PATH, t


@dp.table(
    name=t("bronze", "jobs_raw"),
    comment="Raw daily job files from the She Ships Data jobs feed, ingested with Auto Loader. All columns are strings.",
    table_properties={"quality": "bronze"},
)
def jobs_raw():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.inferColumnTypes", "false")
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        .option("rescuedDataColumn", "_rescued_data")
        .load(LANDING_PATH)
        .select(
            "*",
            F.col("_metadata.file_path").alias("_source_file"),
            F.col("_metadata.file_modification_time").alias("_file_modified_at"),
            F.current_timestamp().alias("_ingested_at"),
        )
    )
