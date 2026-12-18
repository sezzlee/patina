-- no-transaction
CREATE INDEX CONCURRENTLY run_limit_wait_due ON run (limit_wait_at, application_id, id)
WHERE status='waiting_mcp_task' AND limit_wait IS NOT NULL;
