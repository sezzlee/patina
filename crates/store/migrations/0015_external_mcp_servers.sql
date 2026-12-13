-- External MCP servers an operator registers for an application (phase 5.4d).
CREATE TABLE mcp_server (
    application_id uuid NOT NULL REFERENCES application(id) ON DELETE CASCADE,
    id uuid NOT NULL DEFAULT uuidv7(),
    name text NOT NULL CHECK (name ~ '^[a-z][a-z0-9_]{0,31}$'),
    url text NOT NULL CHECK (url ~ '^https://' AND octet_length(url) <= 2048),
    enabled boolean NOT NULL DEFAULT true,
    auth_modes text[] NOT NULL DEFAULT ARRAY['caller_bearer']
        CHECK (cardinality(auth_modes) > 0 AND auth_modes <@ ARRAY['caller_bearer']),
    tool_ceiling jsonb NOT NULL DEFAULT '{"mode":"all"}' CHECK (jsonb_typeof(tool_ceiling) = 'object'),
    max_concurrent_calls smallint NOT NULL DEFAULT 4 CHECK (max_concurrent_calls BETWEEN 1 AND 32),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (application_id, id),
    UNIQUE (application_id, name)
);

-- A run's choice of external servers. The caller's bearer is sealed with the gateway
-- grant key and lives only while the run can still execute.
CREATE TABLE run_mcp_server (
    application_id uuid NOT NULL,
    run_id uuid NOT NULL,
    server_id uuid NOT NULL,
    position smallint NOT NULL CHECK (position BETWEEN 0 AND 7),
    auth_mode text NOT NULL CHECK (auth_mode = 'caller_bearer'),
    tool_policy jsonb NOT NULL CHECK (jsonb_typeof(tool_policy) = 'object'),
    sealed_bearer text CHECK (sealed_bearer ~ '^v1\.'),
    bearer_expires_at timestamptz,
    PRIMARY KEY (application_id, run_id, server_id),
    UNIQUE (application_id, run_id, position),
    FOREIGN KEY (application_id, run_id) REFERENCES run(application_id, id) ON DELETE CASCADE,
    FOREIGN KEY (application_id, server_id) REFERENCES mcp_server(application_id, id) ON DELETE CASCADE
);

CREATE INDEX run_mcp_server_live_bearer ON run_mcp_server (application_id, run_id)
    WHERE sealed_bearer IS NOT NULL;

-- Drop every sealed bearer in the same statement that takes the run out of an executable state.
CREATE FUNCTION clear_run_mcp_bearers() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    UPDATE run_mcp_server
       SET sealed_bearer = NULL
     WHERE (application_id, run_id) = (NEW.application_id, NEW.id) AND sealed_bearer IS NOT NULL;
    RETURN NULL;
END;
$$;

CREATE TRIGGER run_clear_mcp_bearers
AFTER UPDATE OF status ON run
FOR EACH ROW
WHEN (NEW.status NOT IN ('queued', 'running', 'waiting_approval', 'recovering')
      AND OLD.status IS DISTINCT FROM NEW.status)
EXECUTE FUNCTION clear_run_mcp_bearers();
