"""Check your work locally, before you run anything on Databricks.

These tests call YOUR functions in pipeline/utilities/ and compare them with the
numbers the walkthrough expects. They fail with NotImplementedError until you
fill in the TODOs, so run one at a time as you go:

    pytest -q tests -k seed          # Part 4: clean() on the real data
    pytest -q tests -k chaos         # Part 4 + 7: rules and quarantine
    pytest -q tests -k gold          # Part 5 + 6: dedupe and gold


Run from the repo root:
    pip install pyspark pytest
    pytest -q tests

The test reads the landing files the way bronze stores them (every column a
string), then applies the same clean(), rules, quarantine and gold functions the
pipeline uses. Expectations and AUTO CDC are simulated with ordinary filters and
a window, so the numbers match what the pipeline should produce.
"""
import json
import sys
from pathlib import Path

import pytest
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "pipeline"))

from utilities import transforms as tx  # noqa: E402
from utilities.rules import DROP_RULES, FAIL_RULES, WARN_RULES, failed_rules_sql, quarantine_condition  # noqa: E402

SEED = sorted((ROOT / "data" / "seed").glob("*.jsonl"))
CHAOS = sorted((ROOT / "data" / "chaos").glob("*.jsonl"))


@pytest.fixture(scope="session")
def spark():
    s = (SparkSession.builder.master("local[2]").appName("ssd-tests")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.shuffle.partitions", "4")
         .config("spark.ui.enabled", "false").getOrCreate())
    yield s
    s.stop()


def bronze(spark, files):
    """Mimic Auto Loader with inferColumnTypes=false: every top-level column is a string."""
    cols = set()
    for f in files:
        for line in Path(f).open():
            cols |= set(json.loads(line))
    schema = StructType([StructField(c, StringType()) for c in sorted(cols)] +
                        [StructField("_rescued_data", StringType())])
    df = spark.read.schema(schema).json([str(f) for f in files])
    return (df.withColumn("_source_file", F.input_file_name())
              .withColumn("_ingested_at", F.current_timestamp()))


def silver(spark, files):
    cleaned = tx.clean(bronze(spark, files))
    for name, expr in FAIL_RULES.items():
        assert cleaned.where(f"NOT coalesce(({expr}), false)").count() == 0, f"fail rule {name} tripped"
    keep = " AND ".join(f"coalesce(({e}), false)" for e in DROP_RULES.values())
    sightings = cleaned.where(keep)
    quarantine = cleaned.where(quarantine_condition()).withColumn("failed_rules", F.expr(failed_rules_sql()))
    # AUTO CDC SCD1: latest version per uid by last_seen
    w = Window.partitionBy("uid").orderBy(F.col("last_seen").desc())
    jobs = sightings.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")
    return cleaned, sightings, quarantine, jobs


def test_seed_is_clean_and_complete(spark):
    cleaned, sightings, quarantine, jobs = silver(spark, SEED)
    assert cleaned.count() == 355
    assert quarantine.count() == 0, "real data should not break drop rules"
    assert jobs.count() == 355
    row = jobs.where("uid LIKE 'ashby:9e205698%'").first()
    assert row.pay_min == 150000 and row.pay_mid_annual_usd == 190000
    assert row.remote is True and row.us_eligible is True
    assert "Spark" in row.skills and row.posted_at is not None


def test_pay_normalization(spark):
    _, _, _, jobs = silver(spark, SEED)
    hourly = jobs.where("pay_interval = 'hour'").first()
    assert hourly.pay_min_annual_usd == hourly.pay_min * 2080
    cad = jobs.where("pay_currency = 'CAD'").first()
    assert cad.pay_mid_annual_usd is None  # non-USD is not converted


def test_warn_rules_measure_the_real_data(spark):
    _, sightings, _, _ = silver(spark, SEED)
    failures = {n: sightings.where(f"NOT coalesce(({e}), false)").count() for n, e in WARN_RULES.items()}
    print("\nwarn-rule failures on seed:", failures)
    assert failures["pay_listed"] == 150
    assert failures["posted_at_present"] == 71
    assert failures["pay_in_usd"] == 1
    assert failures["pay_parseable"] == 0


def test_chaos_bad_rows_are_quarantined_with_reasons(spark):
    _, sightings, quarantine, jobs = silver(spark, SEED + CHAOS)
    reasons = {r.uid: r.failed_rules for r in quarantine.collect()}
    print("\nquarantine:", reasons)
    assert reasons["chaos:001"] == ["has_title"]
    assert reasons["chaos:002"] == ["has_title"]
    assert reasons["chaos:003"] == ["pay_range_valid"]
    assert reasons["chaos:004"] == ["pay_not_negative"]
    assert reasons["chaos:005"] == ["posted_not_future"]
    assert reasons["chaos:006"] == ["has_company"]
    assert reasons[None] == ["valid_uid"]
    assert len(reasons) == 7
    # EUR row is only a warning, so it is kept
    assert sightings.where("uid = 'chaos:008'").count() == 1


def test_cdc_update_and_schema_drift(spark):
    _, sightings, _, jobs = silver(spark, SEED + CHAOS)
    updated_uid = json.loads((ROOT / "data/chaos/chaos_01_bad_rows.jsonl").read_text().splitlines()[-1])["uid"]
    assert sightings.where(f"uid = '{updated_uid}'").count() == 2      # two sightings...
    latest = jobs.where(f"uid = '{updated_uid}'").collect()
    assert len(latest) == 1 and latest[0].pay_min == 130000            # ...one current row
    drift = jobs.where("uid = 'chaos:023'").first()
    assert drift.work_model == "hybrid" and drift.pay_parse_ok is False and drift.pay_min is None
    assert jobs.where("uid = 'chaos:020'").first().work_model == "remote"


def test_gold(spark):
    _, _, _, jobs = silver(spark, SEED)
    roles = tx.unique_roles(jobs)
    assert roles.count() == jobs.select("dedupe_key").distinct().count() == 289
    # ATS copy wins over aggregators
    multi = roles.where("listed_on_sources > 1")
    assert multi.where("source IN ('adzuna','serpapi')").count() <= multi.count()
    outputs = {
        "daily_postings": tx.daily_postings(roles),
        "skill_demand": tx.skill_demand(roles).orderBy(F.desc("roles")),
        "pay_by_seniority": tx.pay_by_seniority(roles),
        "top_companies": tx.top_companies(roles).orderBy(F.desc("roles")),
        "tag_summary": tx.tag_summary(roles).orderBy(F.desc("roles")),
        "source_coverage": tx.source_coverage(jobs),
    }
    for name, df in outputs.items():
        rows = df.limit(8).collect()
        assert rows, name
        print(f"\n--- {name}")
        for r in rows:
            print("  ", r.asDict())
    sen = {r.seniority: r for r in outputs["pay_by_seniority"].collect()}
    assert sen["senior+"].median_pay_usd > sen["mid"].median_pay_usd


def test_free_tier_sees_every_announced_role(spark):
    _, _, _, jobs = silver(spark, SEED)
    roles = tx.unique_roles(jobs)
    announced_keys = jobs.where("announced").select("dedupe_key").distinct().count()
    assert roles.where("announced").count() == announced_keys
