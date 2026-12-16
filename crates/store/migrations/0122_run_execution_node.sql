-- no-transaction
CREATE UNIQUE INDEX CONCURRENTLY run_execution_node ON run(application_id,execution_root_id,execution_node_id) WHERE execution_node_id IS NOT NULL;
