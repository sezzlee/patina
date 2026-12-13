-- A run that waits for an external MCP server's task (phase E.6). PostgreSQL lets a new enum
-- value be used only after the transaction that adds it commits, so it has a migration of its own.
ALTER TYPE run_status ADD VALUE IF NOT EXISTS 'waiting_mcp_task' AFTER 'waiting_approval';
