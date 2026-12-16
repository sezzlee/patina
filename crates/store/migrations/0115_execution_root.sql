-- no-transaction
CREATE INDEX CONCURRENTLY run_execution_root ON run(application_id,execution_root_id,id);
