-- Expand external MCP auth modes to include 'none' and 'application_secret',
-- and store sealed per-server secret headers (expand-only).
ALTER TABLE mcp_server
    ADD COLUMN secret_headers_generation integer NOT NULL DEFAULT 0
        CHECK (secret_headers_generation >= 0),
    DROP CONSTRAINT mcp_server_auth_modes_check,
    ADD CONSTRAINT mcp_server_auth_modes_check CHECK (
        cardinality(auth_modes) > 0
        AND auth_modes <@ ARRAY[
            'caller_bearer',
            'oauth_connection',
            'none',
            'application_secret'
        ]
    );

ALTER TABLE run_mcp_server
    DROP CONSTRAINT run_mcp_server_auth_mode_check,
    ADD CONSTRAINT run_mcp_server_auth_mode_check CHECK (
        auth_mode IN ('caller_bearer', 'oauth_connection', 'none', 'application_secret')
    ),
    DROP CONSTRAINT run_mcp_server_auth_shape,
    ADD CONSTRAINT run_mcp_server_auth_shape CHECK (
        CASE auth_mode
            WHEN 'oauth_connection' THEN
                connection_id IS NOT NULL
                AND sealed_bearer IS NULL
                AND bearer_expires_at IS NULL
            WHEN 'caller_bearer' THEN
                connection_id IS NULL
            ELSE
                connection_id IS NULL
                AND sealed_bearer IS NULL
                AND bearer_expires_at IS NULL
        END
    );

CREATE TABLE mcp_server_secret_header (
    application_id uuid NOT NULL,
    server_id uuid NOT NULL,
    name text NOT NULL CHECK (octet_length(name) BETWEEN 1 AND 128),
    name_lower text GENERATED ALWAYS AS (lower(name)) STORED,
    sealed_value text NOT NULL CHECK (sealed_value ~ '^v1\.'),
    key_id text NOT NULL CHECK (octet_length(key_id) BETWEEN 1 AND 64),
    generation integer NOT NULL CHECK (generation >= 1),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (application_id, server_id, name_lower),
    FOREIGN KEY (application_id, server_id)
        REFERENCES mcp_server(application_id, id) ON DELETE CASCADE
);
