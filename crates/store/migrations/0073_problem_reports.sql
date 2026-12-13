CREATE TABLE run_problem_call (
    application_id uuid NOT NULL,
    run_id uuid NOT NULL,
    model_step bigint NOT NULL,
    call_digest bytea NOT NULL,
    PRIMARY KEY (application_id, run_id, model_step, call_digest),
    FOREIGN KEY (application_id, run_id) REFERENCES run (application_id, id) ON DELETE CASCADE
);

CREATE TABLE run_problem_summary (
    application_id uuid NOT NULL,
    run_id uuid NOT NULL,
    category text NOT NULL,
    message_digest bytea NOT NULL,
    occurrences bigint NOT NULL DEFAULT 1,
    first_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    last_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (application_id, run_id, category, message_digest),
    FOREIGN KEY (application_id, run_id) REFERENCES run (application_id, id) ON DELETE CASCADE
);

CREATE TABLE workflow_problem_summary (
    application_id uuid NOT NULL,
    workflow_id uuid NOT NULL,
    category text NOT NULL,
    message_digest bytea NOT NULL,
    occurrences bigint NOT NULL DEFAULT 1,
    first_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    last_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (application_id, workflow_id, category, message_digest),
    FOREIGN KEY (application_id, workflow_id) REFERENCES workflow (application_id, id) ON DELETE CASCADE
);
