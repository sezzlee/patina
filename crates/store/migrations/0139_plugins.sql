CREATE TABLE plugin (
    id uuid PRIMARY KEY DEFAULT uuidv7(),
    application_id uuid NOT NULL REFERENCES application(id) ON DELETE CASCADE,
    name text NOT NULL CHECK (octet_length(name) <= 64 AND name COLLATE "C" ~ '^[a-z0-9]+(-[a-z0-9]+)*$'),
    marketplace text NOT NULL,
    repository text NOT NULL,
    path text NOT NULL,
    commit text NOT NULL CHECK (commit COLLATE "C" ~ '^[0-9a-f]{40}$'),
    version text,
    description text,
    unsupported jsonb NOT NULL DEFAULT '[]',
    installed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE (application_id, name),
    UNIQUE (application_id, id)
);

ALTER TABLE skill
    DROP CONSTRAINT skill_name_check,
    ADD CONSTRAINT skill_name_check CHECK (
        name COLLATE "C" ~ '^[a-z0-9]+(-[a-z0-9]+)*(:[a-z0-9]+(-[a-z0-9]+)*)?$'
        AND octet_length(split_part(name, ':', 1)) <= 64
        AND octet_length(split_part(name, ':', 2)) <= 64
    ),
    ADD COLUMN plugin_id uuid,
    ADD CHECK ((plugin_id IS NULL) = (strpos(name, ':') = 0)),
    ADD FOREIGN KEY (application_id, plugin_id) REFERENCES plugin(application_id, id) ON DELETE RESTRICT;

-- Keep the upstream key stable across local name collisions and URL changes.
ALTER TABLE mcp_server
    ADD COLUMN plugin_id uuid,
    ADD COLUMN plugin_key text,
    ADD COLUMN plugin_status text,
    ADD COLUMN plugin_header_names text[],
    ADD COLUMN plugin_redirect_uri text,
    ADD CHECK (plugin_id IS NULL OR plugin_key IS NOT NULL),
    ADD FOREIGN KEY (application_id, plugin_id) REFERENCES plugin(application_id, id) ON DELETE RESTRICT;

CREATE INDEX skill_plugin ON skill (application_id, plugin_id) WHERE plugin_id IS NOT NULL;
CREATE INDEX mcp_server_plugin ON mcp_server (application_id, plugin_id) WHERE plugin_id IS NOT NULL;
