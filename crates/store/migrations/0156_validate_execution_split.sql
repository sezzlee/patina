ALTER TABLE workflow_call VALIDATE CONSTRAINT workflow_call_destination, VALIDATE CONSTRAINT workflow_call_split;
ALTER TABLE session VALIDATE CONSTRAINT session_split_owner;
