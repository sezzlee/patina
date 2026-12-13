-- Whether the authorization server promised RFC 9207 `iss` in its callback, read when the
-- attempt sent the browser there. Until then the callback is held to requiring it.
ALTER TABLE mcp_oauth_state ADD COLUMN issuer_in_callback boolean NOT NULL DEFAULT true;

-- Leaving the active state also forgets the end user's standing tool choices: the next grant
-- may be for another upstream account.
CREATE OR REPLACE FUNCTION retire_mcp_oauth_grant() RETURNS trigger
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
