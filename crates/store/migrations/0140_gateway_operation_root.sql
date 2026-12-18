ALTER TABLE gateway_operation ADD COLUMN execution_root_id uuid;

-- Older workers still insert operations during a rolling deployment.
CREATE FUNCTION pin_gateway_operation_root() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    SELECT r.execution_root_id INTO NEW.execution_root_id
    FROM run r WHERE (r.application_id,r.id)=(NEW.application_id,NEW.run_id);
    RETURN NEW;
END;
$$;
CREATE TRIGGER pin_gateway_operation_root BEFORE INSERT ON gateway_operation
    FOR EACH ROW EXECUTE FUNCTION pin_gateway_operation_root();

CREATE FUNCTION workflow_step_has_write(app uuid, root uuid, flow uuid, step_ordinal integer, through_attempt integer)
RETURNS boolean LANGUAGE sql STABLE AS $$
    SELECT EXISTS (
        SELECT FROM gateway_operation o JOIN run r
          ON (r.application_id,r.execution_root_id,r.id)=(o.application_id,o.execution_root_id,o.run_id)
        WHERE (o.application_id,o.execution_root_id)=(app,root)
          AND (r.workflow_id,r.workflow_step_ordinal)=(flow,step_ordinal)
          AND r.workflow_step_attempt <= through_attempt
          AND o.effect='write' AND o.state <> 'pending'
          AND NOT (o.state='failed' AND EXISTS (
              SELECT FROM run_input i
              WHERE (i.application_id,i.run_id,i.id)=(app,o.run_id,o.input_id)
                AND i.resolution IN ('decline','expired','revoked')))
    )
$$;
