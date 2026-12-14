-- no-transaction
CREATE UNIQUE INDEX CONCURRENTLY gateway_input_operation ON gateway_operation(application_id,run_id,input_id) WHERE input_id IS NOT NULL;
