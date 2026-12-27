-- The input itself is immutable until resolution and visible to operators.
CREATE TABLE gateway_approval_arguments (
    application_id uuid NOT NULL,
    run_id uuid NOT NULL,
    input_id uuid NOT NULL,
    sealed_arguments text NOT NULL CHECK (sealed_arguments LIKE 'v1.%'),
    PRIMARY KEY (application_id,run_id,input_id),
    FOREIGN KEY (application_id,run_id,input_id)
        REFERENCES run_input(application_id,run_id,id) ON DELETE CASCADE
);

CREATE FUNCTION discard_catalog_arguments() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    DELETE FROM gateway_approval_arguments
        WHERE (application_id,run_id,input_id)=(NEW.application_id,NEW.run_id,NEW.id);
    RETURN NULL;
END;
$$;

CREATE TRIGGER discard_catalog_arguments AFTER UPDATE OF state ON run_input
    FOR EACH ROW WHEN (NEW.source='gateway' AND NEW.state <> 'open')
    EXECUTE FUNCTION discard_catalog_arguments();
