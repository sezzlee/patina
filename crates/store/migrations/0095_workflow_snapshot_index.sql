-- no-transaction
CREATE INDEX CONCURRENTLY workflow_snapshot_idx ON workflow(application_id,snapshot_id) WHERE snapshot_id IS NOT NULL;
