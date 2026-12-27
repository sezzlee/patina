-- Retain the mode even if a pin is missing or the registration has changed.
ALTER TABLE run ADD COLUMN user_catalog_digest text;
CREATE TRIGGER protect_user_catalog_digest BEFORE UPDATE OF user_catalog_digest ON run
    FOR EACH ROW WHEN (OLD.user_catalog_digest IS DISTINCT FROM NEW.user_catalog_digest)
    EXECUTE FUNCTION protect_run_node();

CREATE FUNCTION worker_supports_user_catalog(adapters jsonb) RETURNS boolean
LANGUAGE sql IMMUTABLE AS $$
    SELECT worker_supports_coordination(adapters) AND coalesce(adapters->'patina' @>
        '{"executionUserCatalogVersion":1,"maintenanceUserCatalogVersion":1}',false)
$$;

CREATE FUNCTION user_catalog_fleet_ready() RETURNS boolean LANGUAGE sql STABLE AS $$
    SELECT coalesce(bool_and(worker_supports_user_catalog(adapters)) AND bool_or(NOT draining),false)
    FROM worker_registration WHERE expires_at>statement_timestamp()
$$;

-- Serialize incompatible registrations with the final admission check. A
-- rollback can register older workers only after the last such root closes.
CREATE FUNCTION require_user_catalog_worker() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.expires_at>statement_timestamp() THEN
        PERFORM pg_advisory_xact_lock(hashtextextended('patina.user_catalog',0));
        IF EXISTS (SELECT FROM execution_root e
                   JOIN run r ON (r.application_id,r.id)=(e.application_id,e.id)
                   WHERE e.state<>'closed' AND r.user_catalog_digest IS NOT NULL) THEN
            RAISE EXCEPTION 'active user catalogs require execution and maintenance support'
                USING ERRCODE='check_violation', CONSTRAINT='require_user_catalog_worker';
        END IF;
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER require_user_catalog_worker
    BEFORE INSERT OR UPDATE OF adapters,expires_at ON worker_registration
    FOR EACH ROW WHEN (NOT worker_supports_user_catalog(NEW.adapters))
    EXECUTE FUNCTION require_user_catalog_worker();
