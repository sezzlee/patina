ALTER TABLE profile_revision
    ALTER COLUMN deadline_ms DROP NOT NULL,
    ADD COLUMN max_model_calls integer DEFAULT 1000,
    ADD CONSTRAINT profile_model_calls_positive CHECK (max_model_calls > 0) NOT VALID;

ALTER TABLE run
    ALTER COLUMN deadline_ms DROP NOT NULL,
    ADD COLUMN model_calls bigint,
    ADD COLUMN max_total_input_wait_ms bigint,
    ADD COLUMN input_wait_started_at timestamptz,
    ADD COLUMN total_input_wait interval NOT NULL DEFAULT interval '0',
    ADD CONSTRAINT total_input_wait_positive CHECK (max_total_input_wait_ms > 0) NOT VALID;

-- One transition per group of overlapping questions, including waits mirrored
-- from a called workflow. Zero marks a pause without a clock to restore. Keep
-- the NULL transitions for the metrics trigger and the workflow/team clocks.
CREATE FUNCTION accumulate_input_wait() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.paused_budget IS NOT NULL THEN
        NEW.input_wait_started_at := statement_timestamp();
        IF OLD.execution_deadline_at IS NULL AND OLD.deadline_ms IS NULL THEN
            NEW.paused_budget := interval '0';
        END IF;
    ELSE
        IF OLD.input_wait_started_at IS NOT NULL THEN
            NEW.total_input_wait := OLD.total_input_wait +
                greatest(statement_timestamp() - OLD.input_wait_started_at, interval '0');
        END IF;
        NEW.input_wait_started_at := NULL;
        IF OLD.paused_budget = interval '0' THEN
            NEW.execution_deadline_at := NULL;
        END IF;
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER accumulate_run_input_wait BEFORE UPDATE OF paused_budget ON run
FOR EACH ROW WHEN ((OLD.paused_budget IS NULL) <> (NEW.paused_budget IS NULL))
EXECUTE FUNCTION accumulate_input_wait();
