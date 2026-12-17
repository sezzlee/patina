ALTER TABLE application
    ADD COLUMN root_max_model_attempts integer,
    ADD COLUMN root_max_model_turns integer,
    ADD CONSTRAINT root_model_limits CHECK (
        root_max_model_attempts > 0 AND root_max_model_turns > 0
    ) NOT VALID;

ALTER TABLE execution_node
    ADD COLUMN estimated_context_remaining bigint,
    ADD CONSTRAINT nonnegative_context CHECK (estimated_context_remaining >= 0) NOT VALID;
