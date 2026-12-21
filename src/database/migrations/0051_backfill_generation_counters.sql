INSERT OR IGNORE INTO portfolio_snapshot_generation_counters (portfolio_id, valuation_date, next_generation)
SELECT portfolio_id, date, COALESCE(MAX(generation), 0) + 1
FROM portfolio_snapshot_versions
GROUP BY portfolio_id, date;
