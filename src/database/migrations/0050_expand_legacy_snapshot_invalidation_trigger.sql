DROP TRIGGER IF EXISTS portfolio_snapshots_legacy_mutation_invalidates_selection;

CREATE TRIGGER portfolio_snapshots_legacy_mutation_invalidates_selection
AFTER UPDATE OF total_value, total_cost_basis, total_pnl, value_change, value_change_percent,
    cash_balance, portfolio_value_cash_inclusive, realized_pnl, unrealized_pnl,
    dividends, holdings_completeness_status, cash_completeness_status,
    portfolio_completeness_status, created_at
ON portfolio_snapshots
WHEN OLD.current_generation IS NOT NULL
  AND OLD.current_generation = NEW.current_generation
BEGIN
    UPDATE portfolio_snapshots
    SET current_generation = NULL,
        selection_stale = 1
    WHERE portfolio_id = NEW.portfolio_id
      AND date = NEW.date;
END;
