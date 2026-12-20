-- no-transaction
CREATE INDEX CONCURRENTLY IF NOT EXISTS session_split_owner_idx
    ON session (application_id,split_owner_node_id) WHERE split_owner_node_id IS NOT NULL;
