ALTER TABLE application
    ADD COLUMN max_run_mcp_servers integer NOT NULL DEFAULT 64,
    ADD CONSTRAINT application_max_run_mcp_servers_check
        CHECK (max_run_mcp_servers BETWEEN 1 AND 32767) NOT VALID;

ALTER TABLE run_mcp_server
    ADD CONSTRAINT run_mcp_server_nonnegative_position CHECK (position >= 0) NOT VALID,
    DROP CONSTRAINT run_mcp_server_position_check;
