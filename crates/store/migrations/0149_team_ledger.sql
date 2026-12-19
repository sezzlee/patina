-- 0103 renamed the original trigger. 0125 filtered only the second one.
-- Keep both legacy invocation points and their existing firing order.
CREATE OR REPLACE TRIGGER record_team_pause AFTER UPDATE OF paused_budget,status ON run
FOR EACH ROW WHEN (NEW.execution_node_id IS NULL AND (OLD.paused_budget IS DISTINCT FROM NEW.paused_budget OR
      (OLD.paused_budget IS NOT NULL AND NEW.status NOT IN ('running','waiting_mcp_task'))))
EXECUTE FUNCTION team_input_pause();

-- Preserve the original delivery outcome after the recipient becomes busy,
-- finishes or is purged. Legacy receipts have no wake identity.
ALTER TABLE team_message ADD COLUMN wake_run_id uuid;
