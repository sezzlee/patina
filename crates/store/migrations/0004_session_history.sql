CREATE TABLE session_history (
    application_id uuid NOT NULL,
    session_id uuid NOT NULL,
    head_seq bigint NOT NULL DEFAULT 0 CHECK (head_seq >= 0),
    PRIMARY KEY (application_id, session_id),
    FOREIGN KEY (application_id, session_id)
        REFERENCES session (application_id, id) ON DELETE CASCADE
);

CREATE TABLE session_history_turn (
    application_id uuid NOT NULL,
    session_id uuid NOT NULL,
    run_id uuid NOT NULL,
    first_seq bigint NOT NULL CHECK (first_seq > 0),
    last_seq bigint NOT NULL CHECK (last_seq >= first_seq),
    fence integer NOT NULL CHECK (fence > 0),
    provider text NOT NULL CHECK (provider <> ''),
    model text NOT NULL CHECK (model <> ''),
    payload_digest bytea NOT NULL CHECK (octet_length(payload_digest) = 32),
    PRIMARY KEY (application_id, session_id, run_id),
    FOREIGN KEY (application_id, session_id)
        REFERENCES session_history (application_id, session_id) ON DELETE CASCADE
);

CREATE TABLE session_history_item (
    application_id uuid NOT NULL,
    session_id uuid NOT NULL,
    run_id uuid NOT NULL,
    seq bigint NOT NULL CHECK (seq > 0),
    item jsonb NOT NULL CHECK (
        jsonb_typeof(item) = 'object'
        AND (item->'version' = '1'::jsonb) IS TRUE
        AND (jsonb_typeof(item->'message') = 'object') IS TRUE
        AND (item->'message'->>'role' IN ('user', 'assistant')) IS TRUE
        AND (jsonb_typeof(item->'message'->'content') = 'array') IS TRUE
        AND (jsonb_typeof(item->'message'->'metadata') = 'object') IS TRUE
    ),
    PRIMARY KEY (application_id, session_id, seq),
    FOREIGN KEY (application_id, session_id, run_id)
        REFERENCES session_history_turn (application_id, session_id, run_id) ON DELETE CASCADE
);

CREATE INDEX session_history_item_turn_idx
    ON session_history_item (application_id, session_id, run_id);
