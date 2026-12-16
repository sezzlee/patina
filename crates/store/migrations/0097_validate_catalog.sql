ALTER TABLE session VALIDATE CONSTRAINT session_snapshot;
ALTER TABLE run VALIDATE CONSTRAINT run_snapshot;
ALTER TABLE workflow VALIDATE CONSTRAINT workflow_snapshot;
ALTER TABLE workflow_invocation VALIDATE CONSTRAINT workflow_invocation_snapshot;
ALTER TABLE session VALIDATE CONSTRAINT session_execution_target;
ALTER TABLE workflow_invocation VALIDATE CONSTRAINT workflow_invocation_target;
