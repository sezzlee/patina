-- no-transaction
CREATE INDEX CONCURRENTLY gateway_operation_root_write ON gateway_operation(application_id,execution_root_id,run_id)
    WHERE execution_root_id IS NOT NULL AND effect='write';
