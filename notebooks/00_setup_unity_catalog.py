# Databricks notebook source
# MAGIC %md
# MAGIC # 00 · Set up Unity Catalog (Part 1)
# MAGIC
# MAGIC Build this layout:
# MAGIC
# MAGIC ```
# MAGIC <catalog>
# MAGIC ├── landing    -> holds a VOLUME named raw, with a folder raw/jobs/
# MAGIC ├── bronze
# MAGIC ├── silver
# MAGIC ├── gold
# MAGIC ├── serving
# MAGIC └── ops
# MAGIC ```
# MAGIC Give every schema a comment a stranger would understand.

# COMMAND ----------

dbutils.widgets.text("catalog", "ssd_jobs", "Catalog")
catalog = dbutils.widgets.get("catalog").strip()

# Free Edition sometimes refuses CREATE CATALOG. Fall back to the built-in one.
try:
    spark.sql(f"CREATE CATALOG IF NOT EXISTS {catalog}")
except Exception as e:
    print(f"Could not create '{catalog}' ({type(e).__name__}); using 'workspace'.")
    catalog = "workspace"

# COMMAND ----------

# Example: one schema, done for you
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.landing COMMENT 'Raw files from the jobs feed, stored in a volume'")

# TODO: create bronze, silver, gold, serving and ops, each with a comment

# COMMAND ----------

# TODO: create the volume {catalog}.landing.raw
# TODO: create the folder /Volumes/{catalog}/landing/raw/jobs  (hint: dbutils.fs.mkdirs)

print("Use this catalog everywhere:", catalog)
