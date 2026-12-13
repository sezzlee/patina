-- Writes to external MCP servers (phase 5.4d-2). An operator allows them per server; each
-- one is approved by the end user and sent at most once under the run's fence.
ALTER TABLE mcp_server ADD COLUMN allow_writes boolean NOT NULL DEFAULT false;

ALTER TABLE run_approval
    DROP CONSTRAINT run_approval_kind_known,
    ADD CONSTRAINT run_approval_kind_known
        CHECK (kind IN ('command', 'file_change', 'gateway_tool', 'external_tool'));

-- An external write names its server and connection instead of the gateway's generations.
-- No foreign key: the record of a sent write outlives the server and connection it went to.
ALTER TABLE gateway_operation
    ADD COLUMN server_id uuid,
    ADD COLUMN connection_id uuid,
    DROP CONSTRAINT gateway_write_binding,
    ADD CONSTRAINT gateway_write_binding CHECK (
        effect <> 'write' OR (approval_id IS NOT NULL AND tool_call_id IS NOT NULL
          AND tool_name IS NOT NULL AND arguments_sha256 IS NOT NULL
          AND octet_length(arguments_sha256) = 32
          AND CASE WHEN server_id IS NULL
                   THEN registration_generation IS NOT NULL AND grant_generation IS NOT NULL
                        AND connection_id IS NULL
                   ELSE connection_id IS NOT NULL AND registration_generation IS NULL
                        AND grant_generation IS NULL
              END)
    );
