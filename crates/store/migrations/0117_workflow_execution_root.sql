-- no-transaction
CREATE INDEX CONCURRENTLY workflow_execution_root ON workflow(application_id,execution_root_id,id);
