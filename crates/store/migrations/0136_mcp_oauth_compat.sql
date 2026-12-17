-- External MCP OAuth compatibility: record whether an issuer advertises RFC 9207
-- (so issuers without it use per-issuer callback paths per RFC 9700 section 4.4.2)
-- and persist the token endpoint client authentication method.

ALTER TABLE mcp_server
    ADD COLUMN oauth_issuer_in_callback boolean NOT NULL DEFAULT true;

ALTER TABLE mcp_oauth_client
    ADD COLUMN token_endpoint_auth_method text
        CHECK (token_endpoint_auth_method IS NULL
               OR token_endpoint_auth_method IN ('none', 'client_secret_basic', 'client_secret_post')),
    ADD CONSTRAINT mcp_oauth_client_auth_method_secret
        CHECK (token_endpoint_auth_method IS NULL
               OR (token_endpoint_auth_method = 'none') = (sealed_client_secret IS NULL));

UPDATE mcp_oauth_client
   SET token_endpoint_auth_method = CASE
       WHEN sealed_client_secret IS NOT NULL THEN 'client_secret_basic'
       ELSE 'none'
   END
 WHERE token_endpoint_auth_method IS NULL;

ALTER TABLE mcp_oauth_revocation
    ADD COLUMN token_endpoint_auth_method text
        CHECK (token_endpoint_auth_method IS NULL
               OR token_endpoint_auth_method IN ('none', 'client_secret_basic', 'client_secret_post'));

CREATE OR REPLACE FUNCTION queue_mcp_oauth_revocation(retired mcp_oauth_connection) RETURNS void
LANGUAGE sql AS $$
    INSERT INTO mcp_oauth_revocation
        (application_id, connection_id, server_id, tenant_id, actor_id, issuer, resource,
         token_generation, key_id, sealed_access_token, sealed_refresh_token, client_kind,
         client_id, sealed_client_secret, client_generation, token_endpoint_auth_method)
    SELECT retired.application_id, retired.id, retired.server_id, retired.tenant_id,
           retired.actor_id, retired.issuer, retired.resource, retired.token_generation,
           retired.key_id, retired.sealed_access_token, retired.sealed_refresh_token, k.kind,
           k.client_id, k.sealed_client_secret, k.generation, k.token_endpoint_auth_method
      FROM mcp_oauth_client k
     WHERE (k.application_id, k.server_id) = (retired.application_id, retired.server_id)
       AND retired.key_id IS NOT NULL
       AND (retired.sealed_access_token IS NOT NULL OR retired.sealed_refresh_token IS NOT NULL);
$$;
