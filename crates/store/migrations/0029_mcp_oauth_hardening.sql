-- A client Router registered itself at the authorization server (RFC 7591). Such a server
-- may issue a secret, and that secret may expire.
ALTER TABLE mcp_oauth_client
    DROP CONSTRAINT mcp_oauth_client_kind_check,
    ADD CONSTRAINT mcp_oauth_client_kind_check
        CHECK (kind IN ('preregistered', 'metadata_document', 'dynamic')),
    DROP CONSTRAINT mcp_oauth_client_check,
    ADD CONSTRAINT mcp_oauth_client_check
        CHECK (kind IN ('preregistered', 'dynamic') OR sealed_client_secret IS NULL),
    ADD COLUMN client_secret_expires_at timestamptz,
    ADD CONSTRAINT mcp_oauth_client_secret_expiry
        CHECK (client_secret_expires_at IS NULL
               OR (kind = 'dynamic' AND sealed_client_secret IS NOT NULL));

-- The connection grant a parked task's call ran on. A task is polled and answered only while
-- the end user's connection still carries that grant: authorizing again may mean another
-- upstream account. Tasks parked before this column are not pinned.
ALTER TABLE run_mcp_task ADD COLUMN grant_generation integer;
