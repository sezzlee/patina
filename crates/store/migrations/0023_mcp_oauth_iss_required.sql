-- RFC 9207 iss is required again from every authorization server, so an attempt no longer
-- records whether its server promised it.
ALTER TABLE mcp_oauth_state DROP COLUMN issuer_in_callback;
