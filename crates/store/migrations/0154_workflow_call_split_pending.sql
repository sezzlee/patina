-- no-transaction
CREATE INDEX CONCURRENTLY IF NOT EXISTS workflow_call_split_pending
    ON workflow_call (application_id,split_group_id) WHERE state='waiting' AND split_group_id IS NOT NULL;
