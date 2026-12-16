-- no-transaction
CREATE UNIQUE INDEX CONCURRENTLY workflow_execution_node ON workflow(application_id,execution_root_id,execution_node_id) WHERE execution_node_id IS NOT NULL;
