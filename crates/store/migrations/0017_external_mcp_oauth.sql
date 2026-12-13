-- Router-managed OAuth for external MCP servers (phase 5.4d-2, S2). An end user of an
-- application connects their own account once; runs then select the connection by id.

ALTER TABLE mcp_server
    DROP CONSTRAINT mcp_server_auth_modes_check,
    ADD CONSTRAINT mcp_server_auth_modes_check
        CHECK (cardinality(auth_modes) > 0
               AND auth_modes <@ ARRAY['caller_bearer', 'oauth_connection']),
    -- The authorization server and protected resource verified at registration. A change
    -- to either retires every grant made against the old pair.
    ADD COLUMN oauth_issuer text CHECK (oauth_issuer ~ '^https://' AND octet_length(oauth_issuer) <= 2048),
    ADD COLUMN oauth_resource text CHECK (oauth_resource ~ '^https://' AND octet_length(oauth_resource) <= 2048),
    ADD COLUMN oauth_scopes text[] NOT NULL DEFAULT '{}'
        CHECK (cardinality(oauth_scopes) <= 32),
    ADD CONSTRAINT mcp_server_oauth_target
        CHECK (NOT ('oauth_connection' = ANY (auth_modes))
               OR (oauth_issuer IS NOT NULL AND oauth_resource IS NOT NULL));

-- How Router identifies itself to one server's authorization server: a client the
-- operator registered there, or Router's Client ID Metadata Document.
CREATE TABLE mcp_oauth_client (
    application_id uuid NOT NULL,
    server_id uuid NOT NULL,
    kind text NOT NULL CHECK (kind IN ('preregistered', 'metadata_document')),
    client_id text NOT NULL CHECK (octet_length(client_id) BETWEEN 1 AND 2048),
    sealed_client_secret text CHECK (sealed_client_secret ~ '^v1\.'),
    generation integer NOT NULL DEFAULT 1 CHECK (generation > 0),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (application_id, server_id),
    FOREIGN KEY (application_id, server_id) REFERENCES mcp_server(application_id, id) ON DELETE CASCADE,
    CHECK (kind = 'preregistered' OR sealed_client_secret IS NULL)
);

-- Exact addresses an application lets Router send its users back to after consent.
CREATE TABLE mcp_oauth_return_uri (
    application_id uuid NOT NULL REFERENCES application(id) ON DELETE CASCADE,
    id uuid NOT NULL DEFAULT uuidv7(),
    uri text NOT NULL CHECK (uri ~ '^(https://|[a-z][a-z0-9+.-]*:/)' AND octet_length(uri) <= 2048),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (application_id, id),
    UNIQUE (application_id, uri)
);

-- One end user's grant on one server. Tokens are sealed with the OAuth key ring and
-- bound to every identifier below plus the token generation.
CREATE TABLE mcp_oauth_connection (
    application_id uuid NOT NULL,
    id uuid NOT NULL DEFAULT uuidv7(),
    server_id uuid NOT NULL,
    tenant_id text NOT NULL CHECK (octet_length(tenant_id) BETWEEN 1 AND 256),
    actor_id text NOT NULL CHECK (octet_length(actor_id) BETWEEN 1 AND 256),
    issuer text NOT NULL,
    resource text NOT NULL,
    client_generation integer NOT NULL CHECK (client_generation > 0),
    status text NOT NULL DEFAULT 'pending'
        CHECK (status IN ('pending', 'active', 'reauthorization_required', 'disconnected')),
    granted_scopes text[] NOT NULL DEFAULT '{}',
    grant_generation integer NOT NULL DEFAULT 1 CHECK (grant_generation > 0),
    token_generation integer NOT NULL DEFAULT 0 CHECK (token_generation >= 0),
    key_id text CHECK (octet_length(key_id) BETWEEN 1 AND 64),
    sealed_access_token text CHECK (sealed_access_token ~ '^v1\.'),
    access_expires_at timestamptz,
    sealed_refresh_token text CHECK (sealed_refresh_token ~ '^v1\.'),
    refresh_lease_id uuid,
    refresh_until timestamptz,
    refresh_sent_at timestamptz,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (application_id, id),
    UNIQUE (application_id, server_id, id),
    FOREIGN KEY (application_id, server_id) REFERENCES mcp_server(application_id, id) ON DELETE CASCADE,
    CHECK (status <> 'active'
           OR (sealed_access_token IS NOT NULL AND key_id IS NOT NULL AND token_generation > 0)),
    CHECK (status = 'active'
           OR (sealed_access_token IS NULL AND sealed_refresh_token IS NULL AND refresh_lease_id IS NULL)),
    CHECK ((refresh_lease_id IS NULL) = (refresh_until IS NULL)),
    CHECK (refresh_sent_at IS NULL OR refresh_lease_id IS NOT NULL)
);

-- At most one live connection per end user and server in the pilot.
CREATE UNIQUE INDEX mcp_oauth_connection_one_live
    ON mcp_oauth_connection (application_id, tenant_id, actor_id, server_id)
    WHERE status IN ('pending', 'active', 'reauthorization_required');
CREATE INDEX mcp_oauth_connection_by_actor
    ON mcp_oauth_connection (application_id, tenant_id, actor_id, created_at, id);

-- One consent attempt: a single-use connect ticket, then a single-use callback state.
-- Only digests of the ticket and state are stored.
CREATE TABLE mcp_oauth_state (
    application_id uuid NOT NULL,
    id uuid NOT NULL DEFAULT uuidv7(),
    connection_id uuid NOT NULL,
    grant_generation integer NOT NULL CHECK (grant_generation > 0),
    return_uri_id uuid NOT NULL,
    client_state text CHECK (octet_length(client_state) <= 512),
    scopes text[] NOT NULL,
    ticket_digest bytea NOT NULL CHECK (octet_length(ticket_digest) = 32),
    state_digest bytea NOT NULL CHECK (octet_length(state_digest) = 32),
    sealed_pkce_verifier text NOT NULL CHECK (sealed_pkce_verifier ~ '^v1\.'),
    key_id text NOT NULL CHECK (octet_length(key_id) BETWEEN 1 AND 64),
    expires_at timestamptz NOT NULL,
    ticket_used_at timestamptz,
    callback_used_at timestamptz,
    -- The code is exchanged only once the application confirms, from its own session for
    -- the same end user, so a consent link forwarded to someone else binds nothing.
    confirmation_digest bytea CHECK (octet_length(confirmation_digest) = 32),
    sealed_code text CHECK (sealed_code ~ '^v1\.'),
    confirmed_at timestamptz,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (application_id, id),
    UNIQUE (ticket_digest),
    UNIQUE (state_digest),
    UNIQUE (confirmation_digest),
    CHECK (confirmation_digest IS NULL OR callback_used_at IS NOT NULL),
    CHECK (sealed_code IS NULL OR (confirmation_digest IS NOT NULL AND confirmed_at IS NULL)),
    CHECK (confirmed_at IS NULL OR confirmation_digest IS NOT NULL),
    FOREIGN KEY (application_id, connection_id) REFERENCES mcp_oauth_connection(application_id, id) ON DELETE CASCADE,
    FOREIGN KEY (application_id, return_uri_id) REFERENCES mcp_oauth_return_uri(application_id, id) ON DELETE CASCADE,
    CHECK (callback_used_at IS NULL OR ticket_used_at IS NOT NULL)
);

CREATE INDEX mcp_oauth_state_expiry ON mcp_oauth_state (application_id, expires_at);
CREATE INDEX mcp_oauth_state_connection ON mcp_oauth_state (application_id, connection_id);

-- A run selects either a caller bearer or a connection.
ALTER TABLE run_mcp_server
    DROP CONSTRAINT run_mcp_server_auth_mode_check,
    ADD CONSTRAINT run_mcp_server_auth_mode_check
        CHECK (auth_mode IN ('caller_bearer', 'oauth_connection')),
    ADD COLUMN connection_id uuid,
    ADD CONSTRAINT run_mcp_server_connection
        FOREIGN KEY (application_id, server_id, connection_id)
        REFERENCES mcp_oauth_connection(application_id, server_id, id) ON DELETE CASCADE,
    ADD CONSTRAINT run_mcp_server_auth_shape
        CHECK (CASE auth_mode
                   WHEN 'oauth_connection' THEN connection_id IS NOT NULL AND sealed_bearer IS NULL
                                                AND bearer_expires_at IS NULL
                   ELSE connection_id IS NULL
               END);

CREATE INDEX run_mcp_server_by_connection ON run_mcp_server (application_id, connection_id)
    WHERE connection_id IS NOT NULL;

-- The foreign key proves only that the connection belongs to the application and server.
-- This also binds it to the run's own end user and to the server's current target, so a
-- run can never borrow another user's grant even if a caller skips the store's checks.
CREATE FUNCTION check_run_mcp_connection() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.connection_id IS NULL THEN
        RETURN NEW;
    END IF;
    PERFORM 1
       FROM run r
       JOIN session s ON (s.application_id, s.id) = (r.application_id, r.session_id)
       JOIN mcp_oauth_connection c
         ON (c.application_id, c.server_id, c.id) = (NEW.application_id, NEW.server_id, NEW.connection_id)
       JOIN mcp_server m ON (m.application_id, m.id) = (c.application_id, c.server_id)
      WHERE (r.application_id, r.id) = (NEW.application_id, NEW.run_id)
        AND (c.tenant_id, c.actor_id) = (s.tenant_id, s.actor_id)
        AND c.status = 'active'
        AND (c.issuer, c.resource) = (m.oauth_issuer, m.oauth_resource);
    IF NOT FOUND THEN
        RAISE EXCEPTION 'MCP connection does not belong to this run''s end user'
            USING ERRCODE = 'foreign_key_violation';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER run_mcp_server_check_connection
BEFORE INSERT OR UPDATE OF connection_id, server_id, run_id ON run_mcp_server
FOR EACH ROW EXECUTE FUNCTION check_run_mcp_connection();

-- Leaving the active state, by disconnect, reauthorization or a changed target, drops
-- the tokens and the refresh lease and retires any consent still in flight.
CREATE FUNCTION retire_mcp_oauth_grant() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF OLD.status = 'active' AND NEW.status <> 'active' THEN
        NEW.sealed_access_token := NULL;
        NEW.sealed_refresh_token := NULL;
        NEW.access_expires_at := NULL;
        NEW.refresh_lease_id := NULL;
        NEW.refresh_until := NULL;
        NEW.refresh_sent_at := NULL;
    END IF;
    IF NEW.status = 'disconnected' AND OLD.status <> 'disconnected' THEN
        NEW.grant_generation := OLD.grant_generation + 1;
        DELETE FROM mcp_oauth_state
         WHERE (application_id, connection_id) = (NEW.application_id, NEW.id);
    END IF;
    NEW.updated_at := clock_timestamp();
    RETURN NEW;
END;
$$;

CREATE TRIGGER mcp_oauth_connection_retire
BEFORE UPDATE ON mcp_oauth_connection
FOR EACH ROW EXECUTE FUNCTION retire_mcp_oauth_grant();

-- A changed URL, issuer or resource on the server retires every grant made against it.
CREATE FUNCTION retire_mcp_oauth_on_target_change() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    UPDATE mcp_oauth_connection
       SET status = 'reauthorization_required', grant_generation = grant_generation + 1
     WHERE (application_id, server_id) = (NEW.application_id, NEW.id)
       AND status IN ('pending', 'active');
    DELETE FROM mcp_oauth_state s
     USING mcp_oauth_connection c
     WHERE (s.application_id, s.connection_id) = (c.application_id, c.id)
       AND (c.application_id, c.server_id) = (NEW.application_id, NEW.id);
    RETURN NULL;
END;
$$;

CREATE TRIGGER mcp_server_retire_oauth
AFTER UPDATE OF url, oauth_issuer, oauth_resource ON mcp_server
FOR EACH ROW
WHEN (OLD.url IS DISTINCT FROM NEW.url
      OR OLD.oauth_issuer IS DISTINCT FROM NEW.oauth_issuer
      OR OLD.oauth_resource IS DISTINCT FROM NEW.oauth_resource)
EXECUTE FUNCTION retire_mcp_oauth_on_target_change();
