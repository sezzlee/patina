-- Grants Router has let go of, still sealed, until their authorization server confirms the
-- revocation (RFC 7009) or the retries run out. There are no foreign keys: a grant has to
-- outlive the connection, server or application whose removal retired it.
CREATE TABLE mcp_oauth_revocation (
    application_id uuid NOT NULL,
    id uuid NOT NULL DEFAULT uuidv7(),
    connection_id uuid NOT NULL,
    server_id uuid NOT NULL,
    tenant_id text NOT NULL,
    actor_id text NOT NULL,
    issuer text NOT NULL,
    resource text NOT NULL,
    token_generation integer NOT NULL CHECK (token_generation >= 0),
    key_id text NOT NULL CHECK (octet_length(key_id) BETWEEN 1 AND 64),
    sealed_access_token text CHECK (sealed_access_token ~ '^v1\.'),
    sealed_refresh_token text CHECK (sealed_refresh_token ~ '^v1\.'),
    client_kind text NOT NULL,
    client_id text NOT NULL,
    sealed_client_secret text CHECK (sealed_client_secret ~ '^v1\.'),
    client_generation integer NOT NULL,
    attempts integer NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    next_attempt_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (application_id, id),
    CHECK (sealed_access_token IS NOT NULL OR sealed_refresh_token IS NOT NULL)
);

CREATE INDEX mcp_oauth_revocation_due ON mcp_oauth_revocation (next_attempt_at);

-- The client is copied as it stands now; a grant whose server has no client left cannot
-- authenticate a revocation and is not queued.
CREATE FUNCTION queue_mcp_oauth_revocation(retired mcp_oauth_connection) RETURNS void
LANGUAGE sql AS $$
    INSERT INTO mcp_oauth_revocation
        (application_id, connection_id, server_id, tenant_id, actor_id, issuer, resource,
         token_generation, key_id, sealed_access_token, sealed_refresh_token, client_kind,
         client_id, sealed_client_secret, client_generation)
    SELECT retired.application_id, retired.id, retired.server_id, retired.tenant_id,
           retired.actor_id, retired.issuer, retired.resource, retired.token_generation,
           retired.key_id, retired.sealed_access_token, retired.sealed_refresh_token, k.kind,
           k.client_id, k.sealed_client_secret, k.generation
      FROM mcp_oauth_client k
     WHERE (k.application_id, k.server_id) = (retired.application_id, retired.server_id)
       AND retired.key_id IS NOT NULL
       AND (retired.sealed_access_token IS NOT NULL OR retired.sealed_refresh_token IS NOT NULL);
$$;

-- An active grant that is replaced, by a new consent or by leaving the active state, is
-- queued for revocation before its tokens are dropped.
CREATE OR REPLACE FUNCTION retire_mcp_oauth_grant() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF OLD.status = 'active'
       AND (NEW.status <> 'active' OR NEW.grant_generation <> OLD.grant_generation) THEN
        PERFORM queue_mcp_oauth_revocation(OLD);
    END IF;
    IF OLD.status = 'active' AND NEW.status <> 'active' THEN
        NEW.sealed_access_token := NULL;
        NEW.sealed_refresh_token := NULL;
        NEW.access_expires_at := NULL;
        NEW.refresh_lease_id := NULL;
        NEW.refresh_until := NULL;
        NEW.refresh_sent_at := NULL;
    END IF;
    IF NEW.status <> 'active' AND OLD.status IS DISTINCT FROM NEW.status THEN
        DELETE FROM mcp_tool_permission
         WHERE (application_id, connection_id) = (NEW.application_id, NEW.id);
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

-- Deleting a server, directly or with its application, takes its connections with it.
-- This runs before that cascade, while the connections and the client are still there.
CREATE FUNCTION queue_mcp_server_revocations() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    PERFORM queue_mcp_oauth_revocation(c)
       FROM mcp_oauth_connection c
      WHERE (c.application_id, c.server_id) = (OLD.application_id, OLD.id)
        AND c.status = 'active';
    RETURN OLD;
END;
$$;

CREATE TRIGGER mcp_server_queue_revocations
BEFORE DELETE ON mcp_server
FOR EACH ROW EXECUTE FUNCTION queue_mcp_server_revocations();
