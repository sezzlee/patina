ALTER TABLE execution_root ADD COLUMN requires_workflow_user_catalog boolean;

CREATE FUNCTION worker_supports_workflow_user_catalog(adapters jsonb) RETURNS boolean
LANGUAGE sql IMMUTABLE AS $$
    SELECT worker_supports_user_catalog(adapters) AND coalesce(adapters->'patina' @>
        '{"executionWorkflowUserCatalogVersion":1,"maintenanceWorkflowUserCatalogVersion":1}',false)
$$;

CREATE FUNCTION workflow_user_catalog_fleet_ready() RETURNS boolean LANGUAGE sql STABLE AS $$
    SELECT coalesce(bool_and(worker_supports_workflow_user_catalog(adapters)) AND bool_or(NOT draining),false)
    FROM worker_registration WHERE expires_at>statement_timestamp()
$$;

CREATE FUNCTION guard_workflow_user_catalog_admission() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    PERFORM pg_advisory_xact_lock_shared(hashtextextended('patina.user_catalog',0));
    IF NEW.ledger_format<>2 OR NOT workflow_user_catalog_fleet_ready() THEN
        RAISE EXCEPTION 'workflow user catalogs require execution and maintenance support'
            USING ERRCODE='check_violation', CONSTRAINT='workflow_user_catalog_fleet_ready';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER guard_workflow_user_catalog_admission
    BEFORE INSERT OR UPDATE OF requires_workflow_user_catalog ON execution_root
    FOR EACH ROW WHEN (NEW.requires_workflow_user_catalog)
    EXECUTE FUNCTION guard_workflow_user_catalog_admission();
CREATE TRIGGER protect_workflow_user_catalog_root
    BEFORE UPDATE OF requires_workflow_user_catalog,state ON execution_root
    FOR EACH ROW WHEN (OLD.requires_workflow_user_catalog AND
        (NEW.requires_workflow_user_catalog IS NOT TRUE OR (OLD.state='closed' AND NEW.state<>'closed')))
    EXECUTE FUNCTION protect_run_node();

CREATE FUNCTION require_workflow_user_catalog_worker() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.expires_at>statement_timestamp() THEN
        PERFORM pg_advisory_xact_lock(hashtextextended('patina.user_catalog',0));
        IF EXISTS (SELECT FROM execution_root WHERE state<>'closed' AND requires_workflow_user_catalog) THEN
            RAISE EXCEPTION 'live workflow user catalogs require execution and maintenance support'
                USING ERRCODE='check_violation', CONSTRAINT='require_workflow_user_catalog_worker';
        END IF;
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER require_workflow_user_catalog_worker
    BEFORE INSERT OR UPDATE OF adapters,expires_at ON worker_registration
    FOR EACH ROW WHEN (NOT worker_supports_workflow_user_catalog(NEW.adapters))
    EXECUTE FUNCTION require_workflow_user_catalog_worker();

ALTER TABLE workflow ADD COLUMN user_catalog_digest text,
    ADD COLUMN user_catalog_agent_rights jsonb,
    ADD CONSTRAINT workflow_user_catalog_shape CHECK (
        (user_catalog_digest IS NULL OR user_catalog_digest ~ '^[0-9a-f]{64}$')
        AND (user_catalog_agent_rights IS NULL OR
             (user_catalog_digest IS NOT NULL AND jsonb_typeof(user_catalog_agent_rights)='object'))
    ) NOT VALID;

CREATE TRIGGER protect_workflow_user_catalog BEFORE UPDATE OF user_catalog_digest,user_catalog_agent_rights ON workflow
    FOR EACH ROW WHEN ((OLD.user_catalog_digest,OLD.user_catalog_agent_rights)
        IS DISTINCT FROM (NEW.user_catalog_digest,NEW.user_catalog_agent_rights))
    EXECUTE FUNCTION protect_run_node();

CREATE FUNCTION require_workflow_user_catalog_root() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NOT EXISTS (SELECT FROM execution_root e
        WHERE (e.application_id,e.id,e.tenant_id,e.actor_id) =
              (NEW.application_id,NEW.execution_root_id,NEW.tenant_id,NEW.actor_id)
          AND e.requires_workflow_user_catalog AND e.state='open') THEN
        RAISE EXCEPTION 'workflow user catalog requires a marked execution root'
            USING ERRCODE='check_violation', CONSTRAINT='require_workflow_user_catalog_root';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER require_workflow_user_catalog_root AFTER INSERT ON workflow
    FOR EACH ROW WHEN (NEW.user_catalog_digest IS NOT NULL)
    EXECUTE FUNCTION require_workflow_user_catalog_root();

CREATE TABLE workflow_user_gateway_catalog (
    application_id uuid NOT NULL,
    workflow_id uuid NOT NULL,
    registration_generation bigint NOT NULL CHECK (registration_generation > 0),
    tenant_id text NOT NULL,
    actor_id text NOT NULL,
    gateway_scope_id uuid NOT NULL,
    digest text NOT NULL,
    catalog text NOT NULL CONSTRAINT workflow_catalog_size CHECK (octet_length(catalog) <= 524288),
    CONSTRAINT workflow_catalog_digest CHECK (digest = encode(sha256(convert_to(catalog, 'UTF8')), 'hex')),
    PRIMARY KEY (application_id,workflow_id),
    FOREIGN KEY (application_id,workflow_id) REFERENCES workflow(application_id,id) ON DELETE CASCADE
);

CREATE TRIGGER immutable_user_gateway_catalog BEFORE UPDATE ON workflow_user_gateway_catalog
    FOR EACH ROW EXECUTE FUNCTION immutable_user_gateway_catalog();

CREATE VIEW root_user_gateway_catalog AS
    SELECT e.application_id,e.id AS root_id,c.registration_generation,e.tenant_id,e.actor_id,
           c.session_id,c.gateway_scope_id,c.digest,c.catalog
    FROM execution_root e
    -- LATERAL gives both UNION ALL branches the root key so they can avoid scanning application history.
    CROSS JOIN LATERAL (
        SELECT c.registration_generation,c.session_id,NULL::uuid AS gateway_scope_id,c.digest,c.catalog
        FROM run_user_gateway_catalog c
        JOIN run r ON (r.application_id,r.id,r.execution_root_id,r.execution_node_id,r.session_id,
                       r.gateway_registration_generation,r.user_catalog_digest)=
                      (c.application_id,c.run_id,c.run_id,c.run_id,c.session_id,c.registration_generation,c.digest)
        JOIN session s ON (s.application_id,s.id,s.tenant_id,s.actor_id)=(c.application_id,c.session_id,c.tenant_id,c.actor_id)
        WHERE (c.application_id,c.run_id,c.tenant_id,c.actor_id)=(e.application_id,e.id,e.tenant_id,e.actor_id)
          AND r.workflow_id IS NULL AND s.workflow_id IS NULL
        UNION ALL
        SELECT c.registration_generation,NULL::uuid,c.gateway_scope_id,c.digest,c.catalog
        FROM workflow_user_gateway_catalog c
        JOIN workflow w ON (w.application_id,w.id,w.execution_root_id,w.execution_node_id,w.tenant_id,w.actor_id,
                            w.gateway_registration_generation,w.user_catalog_digest)=
                           (c.application_id,c.workflow_id,c.workflow_id,c.workflow_id,c.tenant_id,c.actor_id,
                            c.registration_generation,c.digest)
        WHERE (c.application_id,c.workflow_id,c.tenant_id,c.actor_id)=(e.application_id,e.id,e.tenant_id,e.actor_id)
          AND w.execution_parent_run_id IS NULL
    ) c;

CREATE FUNCTION check_workflow_catalog_owner() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP='DELETE' THEN
        IF EXISTS (SELECT FROM workflow WHERE (application_id,id)=(OLD.application_id,OLD.workflow_id))
           OR EXISTS (SELECT FROM execution_root WHERE (application_id,id)=(OLD.application_id,OLD.workflow_id)
                      AND state<>'closed') THEN
            RAISE EXCEPTION 'workflow catalog is still owned' USING ERRCODE='check_violation';
        END IF;
    ELSIF NOT EXISTS (SELECT FROM root_user_gateway_catalog
                      WHERE (application_id,root_id)=(NEW.application_id,NEW.workflow_id)
                        AND gateway_scope_id IS NOT NULL) THEN
        RAISE EXCEPTION 'mismatched workflow catalog owner'
            USING ERRCODE='check_violation', CONSTRAINT='workflow_catalog_owner';
    END IF;
    RETURN NULL;
END;
$$;

CREATE TRIGGER check_workflow_catalog_owner AFTER INSERT OR DELETE ON workflow_user_gateway_catalog
    FOR EACH ROW EXECUTE FUNCTION check_workflow_catalog_owner();

CREATE VIEW workflow_gateway_catalog_pin AS
    SELECT w.id AS workflow_id,c.*
    FROM workflow w
    JOIN execution_root e ON (e.application_id,e.id,e.tenant_id,e.actor_id)=
                             (w.application_id,w.execution_root_id,w.tenant_id,w.actor_id)
    JOIN root_user_gateway_catalog c ON (c.application_id,c.root_id,c.tenant_id,c.actor_id,c.registration_generation,c.digest)=
        (w.application_id,w.execution_root_id,w.tenant_id,w.actor_id,w.gateway_registration_generation,w.user_catalog_digest)
    WHERE e.requires_workflow_user_catalog AND w.execution_node_id=w.id;

CREATE VIEW run_gateway_catalog_pin AS
    SELECT c.root_id AS run_id,c.* FROM root_user_gateway_catalog c WHERE c.session_id IS NOT NULL
    UNION ALL
    SELECT r.id,c.application_id,c.root_id,c.registration_generation,c.tenant_id,c.actor_id,
           c.session_id,c.gateway_scope_id,c.digest,c.catalog
    FROM run r
    JOIN workflow_gateway_catalog_pin c ON (c.application_id,c.root_id,c.workflow_id,c.registration_generation,c.digest)=
        (r.application_id,r.execution_root_id,r.workflow_id,r.gateway_registration_generation,r.user_catalog_digest)
    JOIN session s ON (s.application_id,s.id,s.workflow_id,s.tenant_id,s.actor_id)=
        (r.application_id,r.session_id,r.workflow_id,c.tenant_id,c.actor_id)
    JOIN execution_node n ON (n.application_id,n.root_id,n.id,n.run_id,n.parent_id,n.workflow_id,n.attempt_number)=
        (r.application_id,r.execution_root_id,r.id,r.id,r.workflow_id,r.workflow_id,r.workflow_step_attempt)
    JOIN workflow_invocation i ON (i.application_id,i.workflow_id,i.ordinal,i.logical_work_id,i.attempts,i.run_id)=
        (r.application_id,r.workflow_id,r.workflow_step_ordinal,n.logical_work_id,r.workflow_step_attempt,r.id)
    WHERE r.execution_node_id=r.id AND n.kind='workflow_step' AND i.status='running';

CREATE FUNCTION check_workflow_attempt_catalog() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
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

CREATE TRIGGER check_workflow_attempt_catalog AFTER INSERT OR UPDATE OF run_id ON workflow_invocation
    FOR EACH ROW WHEN (NEW.run_id IS NOT NULL AND NEW.request->'gateway'='true'::jsonb)
    EXECUTE FUNCTION check_workflow_attempt_catalog();
