-- no-transaction
CREATE INDEX CONCURRENTLY session_snapshot_idx ON session(application_id,snapshot_id) WHERE snapshot_id IS NOT NULL;
