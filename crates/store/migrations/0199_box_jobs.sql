ALTER TABLE run ADD COLUMN workspace_during_job boolean NOT NULL DEFAULT false;

-- The tool call UUID is also the idempotency key sent to the runner.
CREATE TABLE box_job (
    application_id uuid NOT NULL,
    run_id uuid NOT NULL,
    fence integer NOT NULL,
    tool_call_id uuid NOT NULL,
    number integer NOT NULL CHECK (number > 0),
    final_status jsonb,
    stop_reason text CHECK (stop_reason IN ('run ended', 'run waited', 'worker moved')),
    announced boolean NOT NULL DEFAULT false,
    PRIMARY KEY (application_id, run_id, number),
    UNIQUE (application_id, run_id, tool_call_id),
    FOREIGN KEY (application_id, run_id) REFERENCES run(application_id, id) ON DELETE CASCADE,
    CHECK (final_status IS NULL OR (final_status->>'state' IN
        ('exited','signalled','timed_out','stopped','start_failed')) IS TRUE)
);
