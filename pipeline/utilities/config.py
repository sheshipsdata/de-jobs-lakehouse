"""Pipeline settings, read from the pipeline's Configuration (Settings > Advanced).

Set `ssd.catalog` to the catalog you used in notebooks/00_setup_unity_catalog.
"""
from pyspark.sql import SparkSession

_spark = SparkSession.getActiveSession()

CATALOG = _spark.conf.get("ssd.catalog", "ssd_jobs") if _spark else "ssd_jobs"
LANDING_PATH = f"/Volumes/{CATALOG}/landing/raw/jobs/"


def t(schema: str, name: str) -> str:
    """Fully qualified table name, e.g. t('silver', 'jobs') -> ssd_jobs.silver.jobs."""
    return f"{CATALOG}.{schema}.{name}"
