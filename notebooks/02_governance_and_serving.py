# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Governance and serving (Part 8)
# MAGIC
# MAGIC Publish `serving.jobs_board` and control who sees what:
# MAGIC
# MAGIC | Who | Rows | Salary columns (`pay_*_annual_usd`) |
# MAGIC |---|---|---|
# MAGIC | Free member | only roles where `announced` is TRUE | NULL |
# MAGIC | Pro member (listed in `ops.pro_members`) | every US-eligible role | real values |

# COMMAND ----------

dbutils.widgets.text("catalog", "ssd_jobs", "Catalog")
c = dbutils.widgets.get("catalog").strip()
board = f"{c}.serving.jobs_board"

# COMMAND ----------

# MAGIC %md ## 1 · Who is Pro?

# COMMAND ----------

spark.sql(f"CREATE TABLE IF NOT EXISTS {c}.ops.pro_members (email STRING NOT NULL, added_at TIMESTAMP)")

# TODO: a SQL function {c}.ops.is_pro() RETURNS BOOLEAN
#       TRUE when current_user() is in ops.pro_members (compare in lower case)

# TODO: a row filter function {c}.ops.free_tier_rows(announced BOOLEAN) RETURNS BOOLEAN
#       Pro sees everything; everyone else only announced rows

# TODO: a column mask function {c}.ops.pro_only_pay(pay DOUBLE) RETURNS DOUBLE
#       real value for Pro, NULL for everyone else

# COMMAND ----------

# MAGIC %md ## 2 · Build the serving table
# MAGIC To rebuild it later: drop the row filter and masks first, replace the table, then attach them again.

# COMMAND ----------

# TODO: CREATE OR REPLACE TABLE {board} AS SELECT ... FROM {c}.silver.unique_roles WHERE us_eligible
#       Suggested columns: dedupe_key AS role_id, company, title, location, work_model, remote,
#       seniority, pay_text, pay_min_annual_usd, pay_max_annual_usd, pay_mid_annual_usd,
#       skills, tags, url, source, listed_on_sources, first_seen_date, announced

# TODO: ALTER TABLE ... SET ROW FILTER ... ON (announced)
# TODO: ALTER TABLE ... ALTER COLUMN <each pay_*_annual_usd> SET MASK ...

# COMMAND ----------

# MAGIC %md ## 3 · Tags, comments and grants

# COMMAND ----------

# TODO: table tags (layer, domain) and a column tag marking the salary columns as Pro-only
# TODO: a COMMENT on at least 3 columns
# TODO: grants to `account users`: USE CATALOG, USE SCHEMA on serving and gold,
#       SELECT on the board and on the gold schema (wrap in try/except: Free Edition may refuse some)

# COMMAND ----------

# MAGIC %md ## 4 · Check your work
# MAGIC Count rows and non-NULL salaries as yourself, then add yourself to `ops.pro_members` and count again.
# MAGIC Expected (after Part 7): free 42 roles / 0 salaries, Pro 258 roles / 154 salaries.

# COMMAND ----------

# TODO
