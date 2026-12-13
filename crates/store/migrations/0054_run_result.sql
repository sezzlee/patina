CREATE TABLE run_result (
    application_id uuid NOT NULL,
    session_id uuid NOT NULL,
    run_id uuid NOT NULL,
    fence integer NOT NULL,
    name text NOT NULL,
    object_key text NOT NULL,
    sha256 bytea NOT NULL CHECK (octet_length(sha256) = 32),
    size_bytes integer NOT NULL CHECK (size_bytes > 0),
    published boolean NOT NULL DEFAULT false,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (application_id, session_id, name),
    FOREIGN KEY (application_id, session_id) REFERENCES session (application_id, id) ON DELETE CASCADE
);

CREATE INDEX run_result_pending ON run_result (created_at) WHERE NOT published;
