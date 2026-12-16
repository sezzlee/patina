-- no-transaction
CREATE INDEX CONCURRENTLY workflow_invocation_snapshot_idx ON workflow_invocation(application_id,snapshot_id) WHERE snapshot_id IS NOT NULL;
