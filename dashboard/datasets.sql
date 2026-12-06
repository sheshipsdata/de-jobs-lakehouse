-- =====================================================================
-- AI/BI dashboard datasets for the DE Job Market Lakehouse
-- In the dashboard editor: Data tab -> "Create from SQL", paste one block
-- per dataset, and give it the name shown in the header.
-- If you used a different catalog, find-and-replace "ssd_jobs".
-- =====================================================================


-- ---------------------------------------------------------------------
-- PAGE 1: MARKET INSIGHTS
-- ---------------------------------------------------------------------
-- Two datasets are done for you as references: kpis (page 1) and
-- dq_by_update (page 2, the event-log query). Write the rest yourself.

-- Dataset: kpis
-- Widgets: 5 counters (roles, companies, % remote, % pay listed, median pay)
SELECT
  count(*)                                                         AS unique_roles,
  count(DISTINCT company)                                          AS companies,
  round(avg(cast(remote AS INT)) * 100, 1)                         AS pct_remote,
  round(avg(cast(pay_mid_annual_usd IS NOT NULL AS INT)) * 100, 1) AS pct_pay_listed,
  percentile_approx(pay_mid_annual_usd, 0.5)                       AS median_pay_usd,
  sum(cast(seniority IN ('entry', 'intern') AS INT))               AS entry_level_roles
FROM ssd_jobs.silver.unique_roles
WHERE us_eligible;

-- Dataset: daily_postings
-- Widget: bar (x = first_seen_date, y = new_roles) + line (y = pct_pay_listed)
-- TODO: gold.daily_postings ordered by date

-- Dataset: skill_demand
-- Widget: horizontal bar, top 15 by roles. Tooltip: median_pay_usd, entry_level_roles
-- TODO: top 15 skills by roles from gold.skill_demand

-- Dataset: pay_by_seniority
-- Widget: grouped bar (x = seniority, y = p25 / median / p75)
-- TODO: gold.pay_by_seniority, ordered intern, entry, mid, senior+

-- Dataset: top_companies
-- Widget: table, top 20. Conditional format on pct_pay_listed (0 = red)
-- TODO: top 20 companies by roles from gold.top_companies

-- Dataset: tag_summary
-- Widget: bar (x = tag, y = pct_of_roles)
-- TODO: gold.tag_summary ordered by roles

-- ---------------------------------------------------------------------
-- PAGE 2: PIPELINE HEALTH
-- Requires the pipeline setting that publishes the event log to
-- ssd_jobs.ops.pipeline_event_log (walkthrough Part 3, step 4).
-- ---------------------------------------------------------------------

-- Dataset: dq_by_update
-- Widget: line or stacked bar (x = update_time, y = failed_records, color = rule)
WITH exp AS (
  SELECT
    timestamp,
    origin.update_id AS update_id,
    explode(from_json(
      details:flow_progress.data_quality.expectations,
      'array<struct<name:string, dataset:string, passed_records:bigint, failed_records:bigint>>'
    )) AS e
  FROM ssd_jobs.ops.pipeline_event_log
  WHERE event_type = 'flow_progress'
    AND details:flow_progress.data_quality.expectations IS NOT NULL
)
SELECT
  min(timestamp) OVER (PARTITION BY update_id) AS update_time,
  update_id,
  e.dataset,
  e.name AS rule,
  CASE
    WHEN e.name IN ('valid_uid','has_title','has_company','valid_first_seen',
                    'pay_range_valid','pay_not_negative','posted_not_future') THEN 'drop'
    WHEN e.name = 'known_source' THEN 'fail'
    ELSE 'warn'
  END AS action,
  e.passed_records,
  e.failed_records,
  round(e.failed_records * 100.0 / nullif(e.passed_records + e.failed_records, 0), 1) AS pct_failed
FROM exp;

-- Dataset: dq_rule_totals
-- Widget: table or horizontal bar (rule vs pct_failed, color = action)
-- TODO: same event-log source as dq_by_update, summed per rule: passed, failed, pct_failed

-- Dataset: quarantine_by_rule
-- Widget: bar (x = rule, y = rows)
-- TODO: silver.jobs_quarantine, one row per rule (explode failed_rules) with a row count

-- Dataset: quarantine_rows
-- Widget: table (what exactly got rejected, and from which file)
-- TODO: the quarantined rows themselves, newest first, with the file name taken from _source_file

-- Dataset: ingestion_by_file
-- Widget: bar (x = file, y = rows) - one bar per file Auto Loader picked up
-- TODO: bronze.jobs_raw grouped by file: rows, first _ingested_at, rows with _rescued_data

-- Dataset: dedupe_effect
-- Widget: counter pair or bar - postings in vs unique roles out
-- TODO: two rows: count of silver.jobs vs count of silver.unique_roles
