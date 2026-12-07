"""SILVER: typed, validated, deduplicated jobs (Parts 4 and 5).

Everything below is commented out so the pipeline still runs while you work on
bronze. Uncomment and complete one table at a time, then run the pipeline.

What you're building:

  bronze.jobs_raw
      |-- clean() --> silver.job_sightings    expectations: warn / drop / fail
      |                    |-- AUTO CDC SCD1 --> silver.jobs          latest version per uid
      |                    |-- AUTO CDC SCD2 --> silver.jobs_history  every version
      |                    `-- unique_roles() --> silver.unique_roles  one row per real role
      `-- clean() --> silver.jobs_quarantine   rows that broke a drop rule + which rules
"""
# Make `utilities/` importable even if the pipeline's root folder isn't set to
# this repo's pipeline/ folder (the usual cause of "No module named 'utilities'").
import os, sys
for _d in [os.path.dirname(os.path.abspath(globals().get("__file__", os.getcwd()))), os.getcwd()]:
    for _cand in (_d, os.path.dirname(_d)):
        if os.path.isdir(os.path.join(_cand, "utilities")) and _cand not in sys.path:
            sys.path.insert(0, _cand)

# from pyspark import pipelines as dp
# from pyspark.sql import functions as F
# from utilities.config import t
# from utilities.rules import DROP_RULES, WARN_RULES, FAIL_RULES, quarantine_condition, failed_rules_sql
# from utilities.transforms import clean


# ---- Part 4 ----------------------------------------------------------------
# TODO silver.job_sightings
#   - a @dp.table like 01_bronze.py
#   - stack three expectation decorators: @dp.expect_all(WARN_RULES),
#     @dp.expect_all_or_drop(DROP_RULES), @dp.expect_all_or_fail(FAIL_RULES)
#   - return clean() of a STREAMING read of bronze.jobs_raw (spark.readStream.table)

# TODO silver.jobs_quarantine
#   - same input as job_sightings, no expectations
#   - keep only rows matching quarantine_condition()
#   - add a failed_rules column from failed_rules_sql()


# ---- Part 5 ----------------------------------------------------------------
# TODO silver.jobs (SCD Type 1)
#   - dp.create_streaming_table(...) for the target
#   - dp.create_auto_cdc_flow(target=..., source=..., keys=["uid"],
#                             sequence_by=F.col("last_seen"), stored_as_scd_type="1")

# TODO silver.jobs_history (SCD Type 2)
#   - same pattern, stored_as_scd_type="2"
#   - track_history_column_list = the columns whose change should open a new version
#     (title, location, pay_min, pay_max, pay_currency, pay_interval, remote)

# TODO silver.unique_roles
#   - a @dp.materialized_view (not a streaming table: why?)
#   - unique_roles() over a BATCH read of silver.jobs (spark.read.table)
