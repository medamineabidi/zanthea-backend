ALTER TABLE valuation_invalidation_portfolio_state ADD COLUMN job_id INTEGER REFERENCES portfolio_rebuild_jobs(job_id) ON DELETE RESTRICT;
