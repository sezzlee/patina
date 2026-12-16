-- no-transaction
CREATE INDEX CONCURRENTLY run_snapshot_idx ON run(application_id,snapshot_id) WHERE snapshot_id IS NOT NULL;
