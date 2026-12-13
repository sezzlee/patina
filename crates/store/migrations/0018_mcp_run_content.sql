-- Resources and a prompt the application chose for a run's external MCP server
-- (phase 5.4d-2, E.2). The worker reads them before the first model turn. The choice may
-- carry end-user data, so it is sealed to the run like a caller bearer.
ALTER TABLE run_mcp_server
    ADD COLUMN sealed_content text CHECK (sealed_content ~ '^v1\.');
