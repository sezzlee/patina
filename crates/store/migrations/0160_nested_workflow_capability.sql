CREATE FUNCTION worker_supports_nested_workflow(adapters jsonb) RETURNS boolean
LANGUAGE sql IMMUTABLE AS $$
    SELECT worker_supports_coordination(adapters)
       AND coalesce(adapters#>'{patina,nestedWorkflowVersion}' = '1'::jsonb,false)
$$;

CREATE FUNCTION nested_workflow_fleet_ready() RETURNS boolean LANGUAGE sql STABLE AS $$
    SELECT coalesce(bool_and(worker_supports_nested_workflow(adapters)) AND bool_or(NOT draining),false)
    FROM worker_registration WHERE expires_at>statement_timestamp()
$$;

-- The caller can be claimed before its first workflow_call receipt exists.
ALTER TABLE execution_root ADD COLUMN requires_nested_workflow boolean;

-- Separate statements see a fresh READ COMMITTED snapshot after the lock wait.
CREATE FUNCTION guard_nested_workflow_admission() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    PERFORM pg_advisory_xact_lock_shared(hashtextextended('patina.nested_workflow',0));
    IF NEW.ledger_format<>2 OR NOT nested_workflow_fleet_ready() THEN
        RAISE EXCEPTION 'nested workflows require coordinated execution and a compatible fleet'
            USING ERRCODE='check_violation', CONSTRAINT='nested_workflow_fleet_ready';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER guard_nested_workflow_admission
    BEFORE INSERT OR UPDATE OF requires_nested_workflow ON execution_root
    FOR EACH ROW WHEN (NEW.requires_nested_workflow)
    EXECUTE FUNCTION guard_nested_workflow_admission();
CREATE TRIGGER protect_nested_workflow_root
    BEFORE UPDATE OF requires_nested_workflow,state ON execution_root
    FOR EACH ROW WHEN (OLD.requires_nested_workflow AND
        (NEW.requires_nested_workflow IS NOT TRUE OR (OLD.state='closed' AND NEW.state<>'closed')))
    EXECUTE FUNCTION protect_run_node();

CREATE FUNCTION require_nested_workflow_worker() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.expires_at>statement_timestamp() THEN
        PERFORM pg_advisory_xact_lock(hashtextextended('patina.nested_workflow',0));
        IF EXISTS (SELECT FROM execution_root WHERE state<>'closed' AND requires_nested_workflow) THEN
            RAISE EXCEPTION 'live nested workflow roots require nested workflow support'
                USING ERRCODE='check_violation', CONSTRAINT='require_nested_workflow_worker';
        END IF;
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER require_nested_workflow_worker
    BEFORE INSERT OR UPDATE OF adapters,expires_at ON worker_registration
    FOR EACH ROW WHEN (NOT worker_supports_nested_workflow(NEW.adapters))
    EXECUTE FUNCTION require_nested_workflow_worker();

-- An older API can start a job for a persisted team without inspecting its peers.
CREATE FUNCTION guard_nested_workflow_team() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF EXISTS (
        SELECT FROM team_member m
        JOIN session s ON (s.application_id,s.id)=(m.application_id,m.session_id)
        JOIN execution_snapshot x ON (x.application_id,x.id)=(s.application_id,s.snapshot_id)
        WHERE (m.application_id,m.team_id)=(NEW.application_id,NEW.team_id)
          AND NOT m.revoked AND x.manifest#>'{targets,0}' IS NOT NULL
    ) AND NOT EXISTS (
        SELECT FROM execution_root WHERE (application_id,id)=(NEW.application_id,NEW.execution_root_id)
          AND requires_nested_workflow
    ) THEN
        RAISE EXCEPTION 'team workflow targets require a marked root'
            USING ERRCODE='check_violation', CONSTRAINT='nested_workflow_team_root';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER guard_nested_workflow_team BEFORE INSERT OR UPDATE OF team_id,execution_root_id ON team_job
    FOR EACH ROW EXECUTE FUNCTION guard_nested_workflow_team();
