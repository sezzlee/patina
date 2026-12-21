ALTER TABLE application ADD COLUMN gateway_owns_writes boolean NOT NULL DEFAULT false;

-- Keep existing write bindings valid. Only the application gateway can
-- substitute its own authorization for a Patina input.
ALTER TABLE gateway_operation
    ADD COLUMN gateway_owned boolean NOT NULL DEFAULT false,
    DROP CONSTRAINT gateway_write_binding,
    ADD CONSTRAINT gateway_write_binding CHECK (
        (NOT gateway_owned OR (effect = 'write' AND server_id IS NULL AND input_id IS NULL))
        AND (effect <> 'write' OR (octet_length(consent_digest)=32 AND consent_digest IS NOT NULL
          AND (gateway_owned OR input_id IS NOT NULL OR server_id IS NOT NULL) AND tool_call_id IS NOT NULL
          AND tool_name IS NOT NULL AND arguments_sha256 IS NOT NULL AND octet_length(arguments_sha256)=32
          AND CASE WHEN server_id IS NULL THEN registration_generation IS NOT NULL AND grant_generation IS NOT NULL AND connection_id IS NULL
                   ELSE connection_id IS NOT NULL AND registration_generation IS NULL AND grant_generation IS NULL END))
    ) NOT VALID;

CREATE OR REPLACE FUNCTION execution_gateway_allowed(r run, registration bigint, tool text, writing boolean, definition jsonb)
RETURNS boolean LANGUAGE sql STABLE AS $$
    SELECT r.execution_policy_version<>'root-ledger-v2' OR EXISTS (
        SELECT FROM execution_authority a
        WHERE (a.application_id,a.root_id,a.node_id)=(r.application_id,r.execution_root_id,r.execution_node_id)
          AND (NOT writing OR a.effective#>'{permissions,rights}' ?| ARRAY['forward_approval','gateway_writes'])
          AND a.effective#>'{permissions,rights}' @> jsonb_build_array(jsonb_build_object('gateway',
              jsonb_build_object('registration',registration,'tool',tool,'write',writing,
                'definition',encode(sha256(convert_to(definition::text,'UTF8')),'hex')))))
$$;
