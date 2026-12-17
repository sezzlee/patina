CREATE TABLE operator_cache_warning (
    application_id uuid NOT NULL,
    run_id uuid NOT NULL,
    rule_version integer NOT NULL,
    status text NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'insufficient', 'ok', 'low')),
    evaluated_at timestamptz,
    first_warned_at timestamptz,
    next_check_at timestamptz DEFAULT clock_timestamp(),
    PRIMARY KEY (application_id, run_id, rule_version),
    FOREIGN KEY (application_id, run_id) REFERENCES run (application_id, id) ON DELETE CASCADE
);

CREATE INDEX operator_cache_warning_due_idx
    ON operator_cache_warning (rule_version, next_check_at, application_id, run_id) WHERE next_check_at IS NOT NULL;

-- Enqueue only new completions. The report reads live counters even for older runs.
CREATE FUNCTION enqueue_cache_warning() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO operator_cache_warning (application_id, run_id, rule_version)
    VALUES (NEW.application_id, NEW.id, 1)
    ON CONFLICT (application_id, run_id, rule_version) DO UPDATE SET next_check_at = clock_timestamp();
    RETURN NULL;
END
$$;

CREATE TRIGGER run_enqueue_cache_warning
AFTER UPDATE OF status ON run FOR EACH ROW
WHEN (OLD.status IS DISTINCT FROM NEW.status AND NEW.status IN ('succeeded', 'failed', 'cancelled'))
EXECUTE FUNCTION enqueue_cache_warning();

-- Late settlement (including reconciliation) reopens only an existing evaluation.
CREATE FUNCTION refresh_cache_warning() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    UPDATE operator_cache_warning SET next_check_at = clock_timestamp()
    WHERE (application_id, run_id, rule_version) = (NEW.application_id, NEW.run_id, 1);
    RETURN NULL;
END
$$;

CREATE TRIGGER call_refresh_cache_warning
AFTER UPDATE OF finished_at, input_tokens, cache_read_tokens, cache_write_tokens ON operator_model_call
FOR EACH ROW EXECUTE FUNCTION refresh_cache_warning();
