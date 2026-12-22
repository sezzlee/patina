-- The previous release does not use these limits and reads application rows without keeping
-- the prepared statement, so it keeps working after they are gone. Dropping root_credit_limit
-- also drops root_limits, which is added again for the other columns.
ALTER TABLE application
    DROP COLUMN workflow_credit_limit,
    DROP COLUMN root_credit_limit,
    ADD CONSTRAINT root_limits CHECK (root_service_limit > 0 AND root_execution_limit_us > 0
        AND root_wall_limit_us > 0 AND root_human_wait_limit_us >= 0 AND root_max_depth >= 0
        AND root_max_parallel > 0) NOT VALID;
