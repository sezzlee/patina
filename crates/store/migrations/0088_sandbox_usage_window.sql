-- no-transaction
CREATE INDEX CONCURRENTLY run_sandbox_usage_window ON run (created_at, application_id)
WHERE box_eligible IS NOT NULL;
