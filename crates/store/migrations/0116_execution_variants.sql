-- no-transaction
CREATE INDEX CONCURRENTLY run_execution_variant ON run(application_id,experiment_variant_id,id) WHERE experiment_variant_id IS NOT NULL;
