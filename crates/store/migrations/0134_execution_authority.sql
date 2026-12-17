-- Broaden policy checks atomically. Older admissions still use the original format.
ALTER TABLE execution_root DROP CONSTRAINT execution_root_policy_version_check,
    ADD CONSTRAINT execution_root_policy_version_check CHECK (
        policy_version='root-ledger-v1' OR (policy_version='root-ledger-v2' AND max_depth<=3 AND kind='run')
    ) NOT VALID;
ALTER TABLE run DROP CONSTRAINT run_node_policy,
    ADD CONSTRAINT run_node_policy CHECK (
        (execution_policy_version IN ('root-ledger-v1','root-ledger-v2')) = (execution_node_id IS NOT NULL)
        AND (execution_node_id IS NULL OR execution_root_id IS NOT NULL)) NOT VALID;
ALTER TABLE operator_model_call DROP CONSTRAINT operator_call_policy,
    ADD CONSTRAINT operator_call_policy CHECK (
        (execution_policy_version IN ('root-ledger-v1','root-ledger-v2')) = (execution_node_id IS NOT NULL)
        AND (execution_node_id IS NULL) = (execution_charge_id IS NULL)
        AND (execution_node_id IS NULL OR execution_root_id IS NOT NULL)) NOT VALID;

ALTER TABLE execution_node ADD COLUMN drain_visited_at timestamptz;
CREATE TABLE execution_authority (
    application_id uuid NOT NULL,
    root_id uuid NOT NULL,
    node_id uuid NOT NULL,
    format_version smallint NOT NULL CHECK (format_version=1),
    effective jsonb NOT NULL,
    authority_digest bytea NOT NULL CHECK (octet_length(authority_digest)=32),
    subject_kind text GENERATED ALWAYS AS (effective#>>'{subject,kind}') STORED NOT NULL,
    catalog_entry_id text GENERATED ALWAYS AS (effective#>>'{subject,catalog,0}') STORED,
    catalog_version integer GENERATED ALWAYS AS ((effective#>>'{subject,catalog,1}')::integer) STORED,
    definition_digest text GENERATED ALWAYS AS (effective#>>'{subject,digest}') STORED NOT NULL,
    model text GENERATED ALWAYS AS (effective->>'model') STORED NOT NULL,
    model_source text GENERATED ALWAYS AS (effective->>'choice') STORED NOT NULL,
    PRIMARY KEY (application_id,root_id,node_id),
    FOREIGN KEY (application_id,root_id,node_id) REFERENCES execution_node
);
CREATE TRIGGER immutable_authority BEFORE UPDATE OR DELETE ON execution_authority
    FOR EACH ROW EXECUTE FUNCTION protect_run_node();

CREATE FUNCTION check_execution_authority() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF EXISTS (SELECT FROM execution_root WHERE (application_id,id)=(NEW.application_id,NEW.root_id)
               AND policy_version='root-ledger-v2') AND NOT EXISTS (
        SELECT FROM execution_authority a JOIN run r ON
            (r.application_id,r.execution_root_id,r.execution_node_id)=(a.application_id,a.root_id,a.node_id)
        WHERE (a.application_id,a.root_id,a.node_id,a.authority_digest)=
              (NEW.application_id,NEW.root_id,NEW.id,NEW.authority_digest)
          AND r.execution_policy_version='root-ledger-v2' AND r.id=NEW.run_id
          AND r.execution_parent_run_id IS NOT DISTINCT FROM NEW.parent_id AND a.subject_kind='agent'
    ) THEN
        RAISE EXCEPTION 'missing execution authority or run' USING ERRCODE='check_violation';
    END IF;
    RETURN NULL;
END;
$$;
CREATE CONSTRAINT TRIGGER check_execution_authority AFTER INSERT ON execution_node
    DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION check_execution_authority();

CREATE FUNCTION require_authority_worker() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.expires_at > statement_timestamp() AND NOT worker_supports_policy(NEW.adapters,'root-ledger-v2') THEN
        RAISE EXCEPTION 'incompatible execution policy capabilities' USING ERRCODE='check_violation';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER require_authority_worker BEFORE INSERT OR UPDATE OF adapters,expires_at ON worker_registration
    FOR EACH ROW EXECUTE FUNCTION require_authority_worker();
ALTER TABLE worker_registration DISABLE TRIGGER require_authority_worker;

CREATE OR REPLACE FUNCTION require_run_credit_hold() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF NEW.execution_policy_version IN ('root-ledger-v1','root-ledger-v2') THEN
        IF NOT EXISTS (
            SELECT FROM execution_root e JOIN execution_node n ON (n.application_id,n.root_id)=(e.application_id,e.id)
            JOIN execution_allocation a ON (a.application_id,a.root_id,a.node_id)=(n.application_id,n.root_id,n.id)
            JOIN session s ON (s.application_id,s.tenant_id,s.actor_id)=(e.application_id,e.tenant_id,e.actor_id)
            WHERE (e.application_id,e.id,n.id,n.run_id,s.id)=
                  (NEW.application_id,NEW.execution_root_id,NEW.execution_node_id,NEW.id,NEW.session_id)
              AND n.delegation_id IS NULL AND a.dimension='credit' AND a.granted > 0
        ) OR EXISTS (SELECT FROM credit_reservation c WHERE (c.application_id,c.run_id)=(NEW.application_id,NEW.id)
                     AND NOT c.ledger_projection) THEN
            RAISE EXCEPTION 'missing funded execution node' USING ERRCODE='check_violation', CONSTRAINT='run_requires_credit_hold';
        END IF;
        RETURN NULL;
    END IF;
    IF EXISTS (
        SELECT 1 FROM session s JOIN credit_allocation a USING (application_id, tenant_id)
        WHERE s.application_id = NEW.application_id AND s.id = NEW.session_id
          AND NOT EXISTS (
              SELECT 1 FROM credit_entry e
              WHERE (e.application_id, e.tenant_id, e.run_id) = (a.application_id, a.tenant_id, NEW.id)
                AND e.kind = 'reserve' AND e.revision = 1
          )
    ) THEN
        RAISE EXCEPTION 'An allocated workspace requires a credit hold'
            USING ERRCODE = 'check_violation', CONSTRAINT = 'run_requires_credit_hold';
    END IF;
    RETURN NULL;
END;
$$;

CREATE FUNCTION execution_server_digest(s mcp_server, conn_id uuid, selection jsonb)
RETURNS text LANGUAGE sql STABLE AS $$
    SELECT encode(sha256(convert_to(jsonb_build_array(s.id,s.url,s.tool_ceiling,conn_id,selection,
       ARRAY(SELECT p.tool_name FROM mcp_tool_permission p
              WHERE (p.application_id,p.connection_id)=(s.application_id,conn_id)
                AND p.permission='never' ORDER BY p.tool_name),
       (SELECT c.grant_generation FROM mcp_oauth_connection c
        WHERE (c.application_id,c.server_id,c.id)=(s.application_id,s.id,conn_id))
    )::text,'UTF8')),'hex')
$$;

CREATE FUNCTION execution_gateway_allowed(r run, registration bigint, tool text, writing boolean, definition jsonb)
RETURNS boolean LANGUAGE sql STABLE AS $$
    SELECT r.execution_policy_version<>'root-ledger-v2' OR EXISTS (
        SELECT FROM execution_authority a
        WHERE (a.application_id,a.root_id,a.node_id)=(r.application_id,r.execution_root_id,r.execution_node_id)
          AND a.effective#>'{permissions,rights}' @> jsonb_build_array(jsonb_build_object('gateway',
              jsonb_build_object('registration',registration,'tool',tool,'write',writing,
                'definition',encode(sha256(convert_to(definition::text,'UTF8')),'hex')))))
$$;

CREATE FUNCTION execution_external_allowed(r run, s mcp_server, m run_mcp_server, writing boolean)
RETURNS boolean LANGUAGE sql STABLE AS $$
    SELECT r.execution_policy_version<>'root-ledger-v2' OR EXISTS (
        SELECT FROM execution_authority a, jsonb_array_elements(a.effective#>'{permissions,rights}') AS granted(item)
        WHERE (a.application_id,a.root_id,a.node_id)=(r.application_id,r.execution_root_id,r.execution_node_id)
          AND item#>>'{external,server}'=s.id::text
          AND item#>>'{external,policy}'=execution_server_digest(s,m.connection_id,m.tool_policy)
          AND (NOT writing OR item#>>'{external,write}'='true'))
$$;
