CREATE OR REPLACE FUNCTION check_workflow_attempt_catalog() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP='UPDATE' AND NEW.run_id IS NOT DISTINCT FROM OLD.run_id THEN RETURN NULL; END IF;
    IF EXISTS (SELECT FROM workflow w WHERE (w.application_id,w.id)=(NEW.application_id,NEW.workflow_id)
               AND w.user_catalog_digest IS NOT NULL)
       AND NOT EXISTS (SELECT FROM run_gateway_catalog_pin c
                       JOIN run r ON (r.application_id,r.id)=(c.application_id,c.run_id)
                       WHERE (r.application_id,r.id,r.workflow_id,r.workflow_step_ordinal,r.workflow_step_attempt)=
                             (NEW.application_id,NEW.run_id,NEW.workflow_id,NEW.ordinal,NEW.attempts)) THEN
        RAISE EXCEPTION 'gateway attempt requires the workflow catalog'
            USING ERRCODE='check_violation', CONSTRAINT='workflow_attempt_catalog';
    END IF;
    RETURN NULL;
END;
$$;
