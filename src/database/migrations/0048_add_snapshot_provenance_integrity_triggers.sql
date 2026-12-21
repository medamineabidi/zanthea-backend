CREATE TRIGGER portfolio_snapshot_inputs_no_update
BEFORE UPDATE ON portfolio_snapshot_inputs
BEGIN
    SELECT RAISE(ABORT, 'portfolio_snapshot_inputs is immutable');
END;

CREATE TRIGGER portfolio_snapshot_inputs_no_delete
BEFORE DELETE ON portfolio_snapshot_inputs
BEGIN
    SELECT RAISE(ABORT, 'portfolio_snapshot_inputs is immutable');
END;

CREATE TRIGGER snapshot_transaction_inputs_no_update
BEFORE UPDATE ON snapshot_transaction_inputs
BEGIN
    SELECT RAISE(ABORT, 'snapshot_transaction_inputs is immutable');
END;

CREATE TRIGGER snapshot_transaction_inputs_no_delete
BEFORE DELETE ON snapshot_transaction_inputs
BEGIN
    SELECT RAISE(ABORT, 'snapshot_transaction_inputs is immutable');
END;

CREATE TRIGGER quote_observation_set_members_no_update
BEFORE UPDATE ON quote_observation_set_members
BEGIN
    SELECT RAISE(ABORT, 'quote_observation_set_members is immutable');
END;

CREATE TRIGGER quote_observation_set_members_no_delete
BEFORE DELETE ON quote_observation_set_members
BEGIN
    SELECT RAISE(ABORT, 'quote_observation_set_members is immutable');
END;

CREATE TRIGGER fx_observation_set_members_no_update
BEFORE UPDATE ON fx_observation_set_members
BEGIN
    SELECT RAISE(ABORT, 'fx_observation_set_members is immutable');
END;

CREATE TRIGGER fx_observation_set_members_no_delete
BEFORE DELETE ON fx_observation_set_members
BEGIN
    SELECT RAISE(ABORT, 'fx_observation_set_members is immutable');
END;

CREATE TRIGGER portfolio_snapshot_position_inputs_no_update
BEFORE UPDATE ON portfolio_snapshot_position_inputs
BEGIN
    SELECT RAISE(ABORT, 'portfolio_snapshot_position_inputs is immutable');
END;

CREATE TRIGGER portfolio_snapshot_position_inputs_no_delete
BEFORE DELETE ON portfolio_snapshot_position_inputs
BEGIN
    SELECT RAISE(ABORT, 'portfolio_snapshot_position_inputs is immutable');
END;

CREATE TRIGGER portfolio_snapshot_position_issues_no_update
BEFORE UPDATE ON portfolio_snapshot_position_issues
BEGIN
    SELECT RAISE(ABORT, 'portfolio_snapshot_position_issues is immutable');
END;

CREATE TRIGGER portfolio_snapshot_position_issues_no_delete
BEFORE DELETE ON portfolio_snapshot_position_issues
BEGIN
    SELECT RAISE(ABORT, 'portfolio_snapshot_position_issues is immutable');
END;

CREATE TRIGGER portfolio_snapshot_completeness_issues_no_update
BEFORE UPDATE ON portfolio_snapshot_completeness_issues
BEGIN
    SELECT RAISE(ABORT, 'portfolio_snapshot_completeness_issues is immutable');
END;

CREATE TRIGGER portfolio_snapshot_completeness_issues_no_delete
BEFORE DELETE ON portfolio_snapshot_completeness_issues
BEGIN
    SELECT RAISE(ABORT, 'portfolio_snapshot_completeness_issues is immutable');
END;

CREATE TRIGGER portfolio_snapshot_position_inputs_quote_consistency_insert
BEFORE INSERT ON portfolio_snapshot_position_inputs
WHEN NEW.quote_observation_set_id IS NOT NULL
BEGIN
    SELECT RAISE(ABORT, 'quote observation reference mismatch')
    WHERE NOT EXISTS (
        SELECT 1
        FROM quote_observation_set_members m
        WHERE m.quote_observation_set_id = NEW.quote_observation_set_id
          AND m.asset_id = NEW.asset_id
          AND m.provider = NEW.price_provider
          AND m.provider_id IS NEW.price_provider_id
          AND m.currency = NEW.price_currency
          AND m.unit = NEW.price_unit
          AND m.adjustment_basis = NEW.price_adjustment_basis
          AND m.actual_date = NEW.price_actual_date
          AND m.price = NEW.price
    )
    OR NEW.quote_observation_set_id <> (
        SELECT v.quote_observation_set_id
        FROM portfolio_snapshot_versions v
        WHERE v.portfolio_id = NEW.portfolio_id
          AND v.date = NEW.date
          AND v.generation = NEW.generation
    );
END;

CREATE TRIGGER portfolio_snapshot_position_inputs_quote_consistency_update
BEFORE UPDATE ON portfolio_snapshot_position_inputs
WHEN NEW.quote_observation_set_id IS NOT NULL
BEGIN
    SELECT RAISE(ABORT, 'quote observation reference mismatch')
    WHERE NOT EXISTS (
        SELECT 1
        FROM quote_observation_set_members m
        WHERE m.quote_observation_set_id = NEW.quote_observation_set_id
          AND m.asset_id = NEW.asset_id
          AND m.provider = NEW.price_provider
          AND m.provider_id IS NEW.price_provider_id
          AND m.currency = NEW.price_currency
          AND m.unit = NEW.price_unit
          AND m.adjustment_basis = NEW.price_adjustment_basis
          AND m.actual_date = NEW.price_actual_date
          AND m.price = NEW.price
    )
    OR NEW.quote_observation_set_id <> (
        SELECT v.quote_observation_set_id
        FROM portfolio_snapshot_versions v
        WHERE v.portfolio_id = NEW.portfolio_id
          AND v.date = NEW.date
          AND v.generation = NEW.generation
    );
END;

CREATE TRIGGER portfolio_snapshot_position_inputs_fx_consistency_insert
BEFORE INSERT ON portfolio_snapshot_position_inputs
WHEN NEW.fx_observation_set_id IS NOT NULL
BEGIN
    SELECT RAISE(ABORT, 'fx observation reference mismatch')
    WHERE NOT EXISTS (
        SELECT 1
        FROM fx_observation_set_members m
        WHERE m.fx_observation_set_id = NEW.fx_observation_set_id
          AND m.base_currency = NEW.fx_base_currency
          AND m.quote_currency = NEW.fx_quote_currency
          AND m.actual_rate_date = NEW.fx_actual_rate_date
          AND m.rate = NEW.fx_rate
          AND m.provider = NEW.fx_provider
    )
    OR NEW.fx_observation_set_id <> (
        SELECT v.fx_observation_set_id
        FROM portfolio_snapshot_versions v
        WHERE v.portfolio_id = NEW.portfolio_id
          AND v.date = NEW.date
          AND v.generation = NEW.generation
    );
END;

CREATE TRIGGER portfolio_snapshot_position_inputs_fx_consistency_update
BEFORE UPDATE ON portfolio_snapshot_position_inputs
WHEN NEW.fx_observation_set_id IS NOT NULL
BEGIN
    SELECT RAISE(ABORT, 'fx observation reference mismatch')
    WHERE NOT EXISTS (
        SELECT 1
        FROM fx_observation_set_members m
        WHERE m.fx_observation_set_id = NEW.fx_observation_set_id
          AND m.base_currency = NEW.fx_base_currency
          AND m.quote_currency = NEW.fx_quote_currency
          AND m.actual_rate_date = NEW.fx_actual_rate_date
          AND m.rate = NEW.fx_rate
          AND m.provider = NEW.fx_provider
    )
    OR NEW.fx_observation_set_id <> (
        SELECT v.fx_observation_set_id
        FROM portfolio_snapshot_versions v
        WHERE v.portfolio_id = NEW.portfolio_id
          AND v.date = NEW.date
          AND v.generation = NEW.generation
    );
END;

