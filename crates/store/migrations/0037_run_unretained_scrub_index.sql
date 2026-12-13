-- no-transaction
CREATE INDEX CONCURRENTLY IF NOT EXISTS run_unretained_scrub_idx
    ON run (retention_delivery_until, id)
    WHERE retention = 'none' AND (delivery_result IS NOT NULL OR delivery_failure_message IS NOT NULL);
