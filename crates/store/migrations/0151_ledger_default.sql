-- The store migrator checks all applications under the same transaction and
-- registration lock before applying this switch. Never fund existing tenants
-- or overwrite operator settings as a side effect of the upgrade.
ALTER TABLE application
    ALTER COLUMN execution_policy_version SET DEFAULT 'root-ledger-v2',
    ALTER COLUMN root_credit_limit SET DEFAULT 1000,
    ALTER COLUMN root_service_limit SET DEFAULT 1000000,
    ALTER COLUMN service_input_token_rate SET DEFAULT 1,
    ALTER COLUMN service_output_token_rate SET DEFAULT 2,
    ALTER COLUMN root_execution_limit_us SET DEFAULT 3600000000,
    ALTER COLUMN root_wall_limit_us SET DEFAULT 604800000000,
    ALTER COLUMN root_human_wait_limit_us SET DEFAULT 604800000000,
    ALTER COLUMN root_max_depth SET DEFAULT 3,
    ALTER COLUMN root_max_parallel SET DEFAULT 16,
    ALTER COLUMN root_max_model_attempts SET DEFAULT 1000,
    ALTER COLUMN root_max_model_turns SET DEFAULT 1000;

ALTER TABLE worker_registration ENABLE TRIGGER require_ledger_worker,
                                ENABLE TRIGGER require_authority_worker;

UPDATE application SET execution_policy_version='root-ledger-v2'
WHERE execution_policy_version IS DISTINCT FROM 'root-ledger-v2';
