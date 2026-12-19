-- Private bytes never enter the owning session. Provider requests and
-- responses live in execution_decision, the sealed answer in run_step.
CREATE TABLE execution_delegate_step (
    application_id uuid NOT NULL,
    root_id uuid NOT NULL,
    node_id uuid NOT NULL,
    position integer NOT NULL CHECK (position >= 0),
    payload bytea NOT NULL,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (application_id,root_id,node_id,position),
    FOREIGN KEY (application_id,root_id,node_id) REFERENCES execution_node ON DELETE CASCADE
);
