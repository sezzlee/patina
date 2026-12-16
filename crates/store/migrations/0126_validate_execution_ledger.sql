ALTER TABLE application VALIDATE CONSTRAINT root_limits;
ALTER TABLE run VALIDATE CONSTRAINT run_node_policy, VALIDATE CONSTRAINT run_node_link;
ALTER TABLE workflow VALIDATE CONSTRAINT workflow_node_policy, VALIDATE CONSTRAINT workflow_node_link;
ALTER TABLE team_job VALIDATE CONSTRAINT team_job_node_pair, VALIDATE CONSTRAINT team_job_node_link;
ALTER TABLE workflow_call VALIDATE CONSTRAINT workflow_call_node_pair, VALIDATE CONSTRAINT workflow_call_node_link;
ALTER TABLE operator_model_call VALIDATE CONSTRAINT operator_call_policy,
    VALIDATE CONSTRAINT operator_node_link, VALIDATE CONSTRAINT operator_charge_link;
ALTER TABLE credit_reservation VALIDATE CONSTRAINT projection_per_call;
