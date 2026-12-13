-- Control decisions and observations are separate from the versioned prompt replay
-- format so older binaries can still decode the run steps during rollout.
ALTER TABLE run ADD COLUMN long_run_control boolean NOT NULL DEFAULT false;

CREATE FUNCTION guard_long_run_claim() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF current_setting('patina.long_run_control', true) IS DISTINCT FROM 'on' THEN
        RETURN NULL;
    END IF;
    RETURN NEW;
END;
$$;

-- A previous worker can still claim ordinary queued work. Once a run has
-- entered the new control path, its continuations require a compatible worker.
CREATE TRIGGER run_guard_long_run_claim
BEFORE UPDATE OF status ON run FOR EACH ROW
WHEN (OLD.long_run_control AND OLD.status = 'queued' AND NEW.status = 'running')
EXECUTE FUNCTION guard_long_run_claim();

CREATE TABLE run_control (
    application_id uuid NOT NULL,
    run_id uuid NOT NULL,
    boundary bigint NOT NULL CHECK (boundary > 0),
    event_seq integer NOT NULL,
    kind text NOT NULL CHECK (kind IN (
        'observation', 'loop_warned', 'loop_stopped', 'loop_summary_requested', 'loop_summary',
        'output_recovery', 'output_limit_exhausted', 'credit_allowance_exhausted'
    )),
    payload jsonb NOT NULL,
    PRIMARY KEY (application_id, run_id, kind, boundary),
    FOREIGN KEY (application_id, run_id) REFERENCES run (application_id, id) ON DELETE CASCADE
);

CREATE FUNCTION clear_terminal_run_control() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    DELETE FROM run_control
    WHERE (application_id, run_id) = (NEW.application_id, NEW.id)
      AND kind IN ('observation', 'loop_summary', 'loop_summary_requested', 'output_recovery');
    RETURN NULL;
END;
$$;

CREATE TRIGGER run_clear_terminal_control
AFTER UPDATE OF status ON run FOR EACH ROW
WHEN (NEW.status IN ('succeeded', 'failed', 'cancelled')
      AND OLD.status IS DISTINCT FROM NEW.status)
EXECUTE FUNCTION clear_terminal_run_control();
