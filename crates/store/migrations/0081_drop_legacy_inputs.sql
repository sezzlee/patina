DROP TRIGGER run_clear_mcp_inputs ON run;
DROP FUNCTION clear_run_mcp_inputs();

ALTER TABLE gateway_operation
    DROP CONSTRAINT gateway_write_binding,
    DROP COLUMN approval_id,
    ADD CONSTRAINT gateway_write_binding CHECK (
        effect <> 'write' OR (octet_length(consent_digest)=32 AND consent_digest IS NOT NULL
          AND (input_id IS NOT NULL OR server_id IS NOT NULL) AND tool_call_id IS NOT NULL
          AND tool_name IS NOT NULL AND arguments_sha256 IS NOT NULL AND octet_length(arguments_sha256)=32
          AND CASE WHEN server_id IS NULL THEN registration_generation IS NOT NULL AND grant_generation IS NOT NULL AND connection_id IS NULL
                   ELSE connection_id IS NOT NULL AND registration_generation IS NULL AND grant_generation IS NULL END)
    ) NOT VALID;

DROP TABLE run_approval, run_mcp_input;

ALTER TABLE run_mcp_task
    DROP COLUMN input_ids,
    DROP COLUMN input_rounds,
    DROP COLUMN answered_keys;
