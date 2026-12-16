-- A pending invocation keeps its retry schedule across driver restarts.
ALTER TABLE workflow_invocation ADD COLUMN retry_at timestamptz;
