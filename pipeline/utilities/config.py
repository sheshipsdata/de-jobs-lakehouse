"""Pipeline settings, read from the pipeline's Configuration (Settings > Advanced).

Set `ssd.catalog` to the catalog you used in notebooks/00_setup_unity_catalog.
"""
from pyspark.sql import SparkSession

_spark = SparkSession.getActiveSession()



def _setting(key: str, default: str) -> str:
    """Read a pipeline Configuration value. On serverless, reading a key that isn't
    set raises CONFIG_NOT_AVAILABLE (SQLSTATE 42K0I) even with a default, so fall
    back to the default instead of failing."""
    try:
        return _spark.conf.get(key) or default
    except Exception:
        return default


CATALOG = _setting("ssd.catalog", "ssd_jobs")
LANDING_PATH = f"/Volumes/{CATALOG}/landing/raw/jobs/"


def t(schema: str, name: str) -> str:
    """Fully qualified table name, e.g. t('silver', 'jobs') -> ssd_jobs.silver.jobs."""
    return f"{CATALOG}.{schema}.{name}"
