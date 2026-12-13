-- An end user's standing choice for one tool on their own connection (phase 5.4d-2). No row
-- means the default: read-only tools run, other tools ask. `always_allow` holds only for the
-- tool definition it was given for, so a changed tool asks again.
CREATE TABLE mcp_tool_permission (
    application_id uuid NOT NULL,
    connection_id uuid NOT NULL,
    tool_name text NOT NULL CHECK (octet_length(tool_name) BETWEEN 1 AND 512),
    permission text NOT NULL CHECK (permission IN ('always_allow', 'never')),
    definition_sha256 bytea CHECK (octet_length(definition_sha256) = 32),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (application_id, connection_id, tool_name),
    FOREIGN KEY (application_id, connection_id)
        REFERENCES mcp_oauth_connection (application_id, id) ON DELETE CASCADE,
    CHECK ((permission = 'always_allow') = (definition_sha256 IS NOT NULL))
);

-- The tool definition an external write was asked for, so "always allow" can bind to it.
ALTER TABLE gateway_operation ADD COLUMN definition_sha256 bytea
    CHECK (octet_length(definition_sha256) = 32);
