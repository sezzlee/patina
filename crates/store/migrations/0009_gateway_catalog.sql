CREATE TABLE mcp_server_policy (
    application_id uuid PRIMARY KEY REFERENCES application(id) ON DELETE CASCADE,
    registration_generation bigint NOT NULL CHECK (registration_generation > 0),
    enabled boolean NOT NULL DEFAULT true,
    enable_new_tools boolean NOT NULL DEFAULT false,
    tool_ceiling jsonb NOT NULL DEFAULT '{"mode":"all"}',
    discovery_revision bigint NOT NULL DEFAULT 1 CHECK (discovery_revision > 0),
    discovery_state text NOT NULL DEFAULT 'pending'
        CHECK (discovery_state IN ('pending', 'failed', 'succeeded'))
);

CREATE TABLE mcp_tool_policy (
    application_id uuid NOT NULL REFERENCES mcp_server_policy(application_id) ON DELETE CASCADE,
    id uuid NOT NULL DEFAULT uuidv7(),
    original_name text NOT NULL,
    definition jsonb NOT NULL,
    present boolean NOT NULL DEFAULT true,
    enabled boolean NOT NULL DEFAULT false,
    effect_override text CHECK (effect_override IN ('read', 'write')),
    PRIMARY KEY (application_id, id),
    UNIQUE (application_id, original_name)
);

CREATE TABLE run_mcp_catalog (
    application_id uuid NOT NULL,
    run_id uuid NOT NULL,
    registration_generation bigint NOT NULL CHECK (registration_generation > 0),
    catalog jsonb NOT NULL CHECK (jsonb_typeof(catalog) = 'array'),
    PRIMARY KEY (application_id, run_id),
    FOREIGN KEY (application_id, run_id) REFERENCES run(application_id, id) ON DELETE CASCADE
);

-- Plaintext grants cannot be opened by the new worker. Use the existing
-- registration invalidation path and require fresh submission for queued runs.
SELECT invalidate_gateway_grants(id, -1)
FROM application;

ALTER TABLE run ADD COLUMN gateway_token_digest bytea;

CREATE FUNCTION clear_gateway_token_digest() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.gateway_fenced_token IS NULL THEN
        NEW.gateway_token_digest := NULL;
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER run_z_clear_gateway_token_digest
BEFORE UPDATE ON run
FOR EACH ROW WHEN (OLD.gateway_token_digest IS NOT NULL)
EXECUTE FUNCTION clear_gateway_token_digest();

ALTER TABLE run ADD CONSTRAINT run_gateway_digest_matches_token
    CHECK ((gateway_token_digest IS NULL) = (gateway_fenced_token IS NULL));
