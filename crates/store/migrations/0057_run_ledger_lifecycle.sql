ALTER TABLE run
    ADD COLUMN ledger_unresumable boolean NOT NULL DEFAULT false,
    ADD COLUMN graceful_release boolean NOT NULL DEFAULT false;

-- All terminal writers hold the run row and this runs in their transaction.
CREATE FUNCTION clear_terminal_run_steps() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    DELETE FROM run_step WHERE (application_id, run_id) = (NEW.application_id, NEW.id);
    RETURN NEW;
END;
$$;

CREATE TRIGGER run_clear_terminal_steps
AFTER UPDATE OF status ON run FOR EACH ROW
WHEN (NEW.status IN ('succeeded', 'failed', 'cancelled')
      AND OLD.status IS DISTINCT FROM NEW.status)
EXECUTE FUNCTION clear_terminal_run_steps();
