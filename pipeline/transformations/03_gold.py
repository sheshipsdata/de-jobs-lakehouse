"""GOLD: dashboard-ready materialized views (Part 6).

Commented out until you get here. Each gold table is a @dp.materialized_view that
calls one function from utilities/transforms.py on silver.unique_roles
(source_coverage uses silver.jobs instead).

  gold.daily_postings     gold.skill_demand     gold.pay_by_seniority
  gold.top_companies      gold.tag_summary      gold.source_coverage
"""
# Make `utilities/` importable even if the pipeline's root folder isn't set to
# this repo's pipeline/ folder (the usual cause of "No module named 'utilities'").
import os, sys
for _d in [os.path.dirname(os.path.abspath(globals().get("__file__", os.getcwd()))), os.getcwd()]:
    for _cand in (_d, os.path.dirname(_d)):
        if os.path.isdir(os.path.join(_cand, "utilities")) and _cand not in sys.path:
            sys.path.insert(0, _cand)

# from pyspark import pipelines as dp
# from utilities.config import t
# from utilities import transforms as tx
#
#
# def _roles():
#     return spark.read.table(t("silver", "unique_roles"))
#
#
# TODO: one @dp.materialized_view per gold table, e.g. name=t("gold", "skill_demand")
