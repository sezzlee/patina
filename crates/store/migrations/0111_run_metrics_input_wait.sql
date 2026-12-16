-- A workflow can pause its calling run without opening an input on that run.
CREATE FUNCTION track_run_input_wait() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.paused_budget IS NOT NULL THEN
        UPDATE run_metrics SET paused_at = statement_timestamp()
        WHERE (application_id, run_id) = (NEW.application_id, NEW.id);
    ELSE
        UPDATE run_metrics
        SET active_since = active_since + (statement_timestamp() - paused_at), paused_at = NULL
        WHERE (application_id, run_id) = (NEW.application_id, NEW.id) AND paused_at IS NOT NULL;
    END IF;
    RETURN NULL;
END;
$$;

CREATE TRIGGER run_metrics_input_wait AFTER UPDATE OF paused_budget ON run
FOR EACH ROW WHEN ((OLD.paused_budget IS NULL) <> (NEW.paused_budget IS NULL))
EXECUTE FUNCTION track_run_input_wait();
