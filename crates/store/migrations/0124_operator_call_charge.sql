-- no-transaction
CREATE UNIQUE INDEX CONCURRENTLY operator_call_charge ON operator_model_call(application_id,execution_root_id,execution_charge_id) WHERE execution_charge_id IS NOT NULL;
