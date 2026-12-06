"""Data quality rules for silver, in one place (Part 4).

Each rule is a SQL boolean expression over the CLEANED row. Write every rule so it
can never evaluate to NULL (for example `x IS NULL OR x > 0`), which keeps the
quarantine exact.

One example per group is done. Add the rest.
"""

# Row is removed from silver and lands in the quarantine.
DROP_RULES = {
    "valid_uid": "uid IS NOT NULL AND uid <> ''",
    # TODO has_title          title present and not empty
    # TODO has_company        company present and not empty
    # TODO valid_first_seen   first_seen present
    # TODO pay_range_valid    pay_min is not bigger than pay_max (when both exist)
    # TODO pay_not_negative   neither pay value is below zero
    # TODO posted_not_future  posted_at no later than 1 day after first_seen
}

# Row is kept; failures are only counted. These measure the market and the sources.
WARN_RULES = {
    "posted_at_present": "posted_at IS NOT NULL",
    # TODO pay_listed         some pay information is present
    # TODO us_eligible
    # TODO fresh_posting      posted no more than 60 days before first_seen
    # TODO pay_in_usd
    # TODO pay_parseable      uses the pay_parse_ok column from clean()
    # TODO no_rescued_data
}

# The whole update stops.
FAIL_RULES = {
    "known_source": "source IN ('greenhouse','lever','ashby','usajobs','adzuna','serpapi','workday')",
}


def quarantine_condition() -> str:
    """TODO: return ONE SQL expression that is TRUE when a row breaks at least one
    DROP rule. Hint: join the negated rules with OR, and wrap each in
    coalesce(..., false)."""
    raise NotImplementedError


def failed_rules_sql() -> str:
    """TODO: return a SQL expression that evaluates to an array of the NAMES of the
    drop rules a row broke, e.g. ['has_title'].
    Hint: array(CASE WHEN ... THEN 'name' END, ...) then filter out the NULLs."""
    raise NotImplementedError
