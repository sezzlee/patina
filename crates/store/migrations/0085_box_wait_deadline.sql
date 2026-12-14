-- no-transaction
CREATE INDEX CONCURRENTLY run_box_wait_deadline ON run (execution_deadline_at, id)
WHERE status = 'waiting_mcp_task' AND box_wait_tool_call_id IS NOT NULL;
