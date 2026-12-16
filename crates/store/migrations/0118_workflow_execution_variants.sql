-- no-transaction
CREATE INDEX CONCURRENTLY workflow_execution_variant ON workflow(application_id,experiment_variant_id,id) WHERE experiment_variant_id IS NOT NULL;
