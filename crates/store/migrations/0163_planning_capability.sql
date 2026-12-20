CREATE FUNCTION worker_supports_planning(adapters jsonb) RETURNS boolean
LANGUAGE sql IMMUTABLE AS $$
    SELECT worker_supports_split(adapters)
       AND coalesce(adapters#>'{patina,planningVersion}' = '1'::jsonb,false)
$$;

CREATE FUNCTION planning_fleet_ready() RETURNS boolean LANGUAGE sql STABLE AS $$
    SELECT coalesce(bool_and(worker_supports_planning(adapters)) AND bool_or(NOT draining),false)
    FROM worker_registration WHERE expires_at>statement_timestamp()
$$;

-- A workflow can pin a future owner's digest before the step has a run.
ALTER TABLE execution_root ADD COLUMN requires_planning boolean;

CREATE FUNCTION guard_planning_admission() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    PERFORM pg_advisory_xact_lock_shared(hashtextextended('patina.planning',0));
    -- A separate statement gets a fresh READ COMMITTED snapshot after waiting.
    IF NEW.ledger_format<>2 OR NEW.state<>'open' OR NOT planning_fleet_ready() THEN
        RAISE EXCEPTION 'planning requires coordinated execution and a compatible fleet'
            USING ERRCODE='check_violation', CONSTRAINT='planning_fleet_ready';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER guard_planning_admission
    BEFORE INSERT OR UPDATE OF requires_planning ON execution_root
    FOR EACH ROW WHEN (NEW.requires_planning)
    EXECUTE FUNCTION guard_planning_admission();
CREATE TRIGGER protect_planning_root
    BEFORE UPDATE OF requires_planning,state ON execution_root
    FOR EACH ROW WHEN (OLD.requires_planning AND
        (NEW.requires_planning IS NOT TRUE OR (OLD.state='closed' AND NEW.state<>'closed')))
    EXECUTE FUNCTION protect_run_node();

-- A spawned agent can be the first planner under an ordinary root.
CREATE FUNCTION guard_planning_authority() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.format_version<>2 OR NEW.effective#>>'{subject,kind}' NOT IN ('agent','member')
       OR NOT (NEW.effective#>'{permissions,rights}' ? 'split')
       OR NOT EXISTS (SELECT FROM execution_node n
           WHERE (n.application_id,n.root_id,n.id,n.run_id)=(NEW.application_id,NEW.root_id,NEW.node_id,NEW.node_id)
             AND n.delegation_id IS NULL) THEN
        RAISE EXCEPTION 'invalid planning authority' USING ERRCODE='check_violation';
    END IF;
    UPDATE execution_root SET requires_planning=true
        WHERE (application_id,id)=(NEW.application_id,NEW.root_id) AND requires_planning IS NOT TRUE;
    RETURN NEW;
END;
$$;
CREATE TRIGGER guard_planning_authority BEFORE INSERT ON execution_authority
    FOR EACH ROW WHEN (NEW.effective#>'{permissions,rights}' ? 'amend_own_plan')
    EXECUTE FUNCTION guard_planning_authority();

CREATE FUNCTION require_plan_authority() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NOT EXISTS (SELECT FROM execution_authority a
        WHERE (a.application_id,a.root_id,a.node_id)=(NEW.application_id,NEW.root_id,NEW.owner_node_id)
          AND a.effective#>'{permissions,rights}' ? 'amend_own_plan') THEN
        RAISE EXCEPTION 'missing planning authority' USING ERRCODE='check_violation';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER require_plan_authority BEFORE INSERT ON execution_plan
    FOR EACH ROW EXECUTE FUNCTION require_plan_authority();

CREATE FUNCTION require_planning_worker() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.expires_at>statement_timestamp() THEN
        PERFORM pg_advisory_xact_lock(hashtextextended('patina.planning',0));
        IF EXISTS (SELECT FROM execution_root WHERE state<>'closed' AND requires_planning) THEN
            RAISE EXCEPTION 'live planning roots require planning support'
                USING ERRCODE='check_violation', CONSTRAINT='require_planning_worker';
        END IF;
    END IF;
    RETURN NEW;
END;
$$;
-- Trigger names order the fleet locks as planning, nested workflows, split.
CREATE TRIGGER check_planning_worker
    BEFORE INSERT OR UPDATE OF adapters,expires_at ON worker_registration
    FOR EACH ROW WHEN (NOT worker_supports_planning(NEW.adapters))
    EXECUTE FUNCTION require_planning_worker();

-- An older API can start a job for a persisted team without inspecting its peers.
CREATE FUNCTION guard_planning_team() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF EXISTS (
        SELECT FROM team_member m
        JOIN session s ON (s.application_id,s.id)=(m.application_id,m.session_id)
        JOIN execution_snapshot x ON (x.application_id,x.id)=(s.application_id,s.snapshot_id)
        WHERE (m.application_id,m.team_id)=(NEW.application_id,NEW.team_id)
          AND NOT m.revoked AND x.manifest ? 'requiresPlanning'
    ) AND NOT EXISTS (
        SELECT FROM execution_root WHERE (application_id,id)=(NEW.application_id,NEW.execution_root_id)
          AND requires_planning
    ) THEN
        RAISE EXCEPTION 'team planning settings require a marked root'
            USING ERRCODE='check_violation', CONSTRAINT='planning_team_root';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER guard_planning_team BEFORE INSERT OR UPDATE OF team_id,execution_root_id ON team_job
    FOR EACH ROW EXECUTE FUNCTION guard_planning_team();
