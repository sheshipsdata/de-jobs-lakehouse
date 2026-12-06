# DE Job Market Lakehouse · Starter Repo · She Ships Data

Build an end-to-end Databricks lakehouse on **real data**: the data engineering job postings
the She Ships Data jobs feed collects every day. You'll practice the four skills interviewers
ask about most:

- **Unity Catalog:** catalogs, schemas, volumes, row filters, column masks, grants, lineage
- **Auto Loader:** incremental file ingestion with schema evolution
- **Pipeline expectations:** warn, drop and fail rules, plus a quarantine table
- **AI/BI dashboards:** a market page and a pipeline-health page

Everything runs on **Databricks Free Edition** (free, serverless, no credit card).

**Follow the walkthrough:** _link coming soon_

## What you're building

```
 landing.raw volume (daily .jsonl files)
        │  Auto Loader
        ▼
 bronze.jobs_raw ─────────────────────────────▶ silver.jobs_quarantine
        │  clean() + 15 quality rules                 (rejected rows + reason)
        ▼
 silver.job_sightings ──AUTO CDC──▶ silver.jobs (SCD1) · silver.jobs_history (SCD2)
                                         │  dedupe across sources
                                         ▼
                                 silver.unique_roles ──▶ serving.jobs_board (row filter + masks)
                                         │
                                         ▼
                                 gold: 6 materialized views ──▶ AI/BI dashboard ◀── pipeline event log
```

## What's done for you, and what you build

| Path | Status |
|---|---|
| `data/seed/` | ✅ Real postings: 355 over 2 days, 289 unique roles |
| `data/chaos/` | ✅ Deliberately broken files for Part 7 (synthetic, marked `chaos:`) |
| `notebooks/01_land_files` | ✅ Plays the upstream system: drops files into your volume |
| `pipeline/utilities/config.py` | ✅ Reads your catalog from the pipeline settings |
| `pipeline/transformations/01_bronze.py` | ✅ **Reference table.** Auto Loader into bronze, fully commented. Copy its pattern. |
| `notebooks/00_setup_unity_catalog` | 🛠️ Catalog logic and one schema done; you add the rest |
| `pipeline/utilities/transforms.py` | 🛠️ Helpers done; you write `clean()`, `unique_roles()` and the gold functions |
| `pipeline/utilities/rules.py` | 🛠️ One rule per group done; you write the rest and the quarantine helpers |
| `pipeline/transformations/02_silver.py` | 🛠️ Step-by-step TODOs |
| `pipeline/transformations/03_gold.py` | 🛠️ TODOs |
| `notebooks/02_governance_and_serving` | 🛠️ TODOs with the rules to enforce |
| `dashboard/datasets.sql` | 🛠️ Two reference queries; you write the rest |
| `tests/test_your_work.py` | ✅ Checks your functions against the expected numbers |
| `databricks.yml` | ✅ Optional: deploy the pipeline and job as code |

## Quick start

1. Sign up for [Databricks Free Edition](https://www.databricks.com/learn/free-edition).
2. **Workspace → Create → Git folder**, paste this repo's URL. (Fork it first if you want to push your work.)
3. Run `notebooks/00_setup_unity_catalog` once you've finished its TODOs.
4. Run `notebooks/01_land_files` with `mode = next`.
5. Create a pipeline with root folder `pipeline/` and source `pipeline/transformations/`, add the
   configuration `ssd.catalog` = your catalog, and run it. Bronze works out of the box.
6. Then follow the walkthrough part by part.

## Check your work locally (optional)

```bash
pip install pyspark pytest
pytest -q tests -k seed      # after you write clean() and the rules
pytest -q tests -k chaos     # quarantine and the chaos files
pytest -q tests -k gold      # unique_roles() and gold
```

## Share it

Finished? Post your dashboard screenshot and one finding from the data in the She Ships Data
Discord.
