CREATE FUNCTION worker_supports_split(adapters jsonb) RETURNS boolean
LANGUAGE sql IMMUTABLE AS $$
    SELECT worker_supports_coordination(adapters)
       AND coalesce(adapters#>'{patina,splitVersion}' = '1'::jsonb,false)
$$;

-- Draining workers can still write. At least one worker must accept work.
CREATE FUNCTION split_fleet_ready() RETURNS boolean LANGUAGE sql STABLE AS $$
    SELECT coalesce(bool_and(worker_supports_split(adapters)) AND bool_or(NOT draining),false)
    FROM worker_registration WHERE expires_at>statement_timestamp()
$$;

-- At READ COMMITTED each trigger checks a fresh snapshot after the lock wait.
-- Concurrent admissions share the lock. Only incompatible workers contend.
CREATE FUNCTION guard_split_admission() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    PERFORM pg_advisory_xact_lock_shared(hashtextextended('patina.split',0));
    IF NOT split_fleet_ready() THEN
        RAISE EXCEPTION 'worker fleet cannot admit split groups'
            USING ERRCODE='check_violation', CONSTRAINT='execution_split_fleet_ready';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER guard_split_admission BEFORE INSERT ON execution_split
    FOR EACH ROW EXECUTE FUNCTION guard_split_admission();

CREATE FUNCTION require_split_worker() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.expires_at > statement_timestamp() THEN
        PERFORM pg_advisory_xact_lock(hashtextextended('patina.split',0));
        IF EXISTS (
            SELECT FROM execution_root e
            JOIN execution_split g ON (g.application_id,g.root_id)=(e.application_id,e.id)
            WHERE e.state <> 'closed'
        ) THEN
            RAISE EXCEPTION 'live split groups require split support'
                USING ERRCODE='check_violation', CONSTRAINT='require_split_worker';
        END IF;
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER require_split_worker BEFORE INSERT OR UPDATE OF adapters,expires_at ON worker_registration
    FOR EACH ROW WHEN (NOT worker_supports_split(NEW.adapters))
    EXECUTE FUNCTION require_split_worker();
