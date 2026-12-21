-- A wait can end without another claim. Only the parking fence can publish
-- this candidate. Recovery and resume continue to use their own checkpoints.
CREATE TABLE run_partial_turn (
    application_id uuid NOT NULL,
    run_id uuid NOT NULL,
    fence integer NOT NULL,
    payload jsonb NOT NULL,
    PRIMARY KEY (application_id, run_id),
    FOREIGN KEY (application_id, run_id) REFERENCES run (application_id, id) ON DELETE CASCADE
);
