ALTER TABLE run
    ADD COLUMN durable_fence integer,
    ADD COLUMN recovery_count integer NOT NULL DEFAULT 0,
    ADD COLUMN step_sequence bigint NOT NULL DEFAULT 0,
    ADD COLUMN step_mutation_pending boolean NOT NULL DEFAULT false;

CREATE TABLE run_step (
    application_id uuid NOT NULL,
    run_id uuid NOT NULL,
    sequence bigint NOT NULL,
    fence integer NOT NULL,
    format smallint NOT NULL DEFAULT 1,
    kind text NOT NULL,
    payload jsonb NOT NULL,
    PRIMARY KEY (application_id, run_id, sequence),
    FOREIGN KEY (application_id, run_id) REFERENCES run (application_id, id) ON DELETE CASCADE
);

-- The previous worker can see these rows. A stale claim would start the turn
-- over, and its expiry sweep would discard the checkpoint. Both statements
-- already handle a skipped UPDATE. Keep this guard until that worker retires.
CREATE FUNCTION guard_durable_run_transition() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF OLD.durable_fence IS NOT NULL THEN
        IF OLD.status = 'queued' AND NEW.status = 'running'
           AND NEW.durable_fence IS DISTINCT FROM NEW.fence THEN
            RETURN NULL;
        END IF;
        IF OLD.status IN ('running', 'waiting_approval', 'recovering')
           AND NEW.fence > OLD.fence
           AND NEW.durable_fence IS DISTINCT FROM NEW.fence
           AND NEW.failure_code IS DISTINCT FROM 'tool_gateway_unavailable' THEN
            RETURN NULL;
        END IF;
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER guard_durable_run_transition
BEFORE UPDATE ON run FOR EACH ROW
WHEN (OLD.durable_fence IS NOT NULL AND OLD.fence IS DISTINCT FROM NEW.fence)
EXECUTE FUNCTION guard_durable_run_transition();
