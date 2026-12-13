-- Cleanup obligations outlive session deletion and host moves.
CREATE TABLE session_box (
    application_id uuid NOT NULL,
    session_id uuid NOT NULL,
    generation uuid NOT NULL,
    launcher_host text NOT NULL,
    launcher_instance uuid NOT NULL,
    box_name text NOT NULL,
    state text NOT NULL CHECK (state IN ('active', 'stopped', 'evicting')),
    policy_digest text,
    workspace_generation bytea,
    run_id uuid NOT NULL,
    preparation_id uuid NOT NULL,
    active_until timestamptz NOT NULL,
    idle_ms integer NOT NULL CHECK (idle_ms BETWEEN 60000 AND 604800000),
    last_used_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    retry_at timestamptz NOT NULL DEFAULT '-infinity',
    PRIMARY KEY (application_id, session_id, generation)
);

CREATE UNIQUE INDEX session_box_current ON session_box (application_id, session_id)
    WHERE state IN ('active', 'stopped');
CREATE INDEX session_box_sweep ON session_box (launcher_host, retry_at, last_used_at);
