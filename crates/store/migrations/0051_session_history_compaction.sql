-- Keep the original turn ledger readable by workers from the previous release.
CREATE TABLE session_history_compaction (
    application_id uuid NOT NULL,
    session_id uuid NOT NULL,
    run_id uuid NOT NULL,
    first_seq bigint NOT NULL CHECK (first_seq > 0),
    items jsonb NOT NULL CHECK (jsonb_typeof(items) = 'array' AND jsonb_array_length(items) > 0),
    PRIMARY KEY (application_id, session_id, first_seq),
    FOREIGN KEY (application_id, session_id, run_id)
        REFERENCES session_history_turn (application_id, session_id, run_id) ON DELETE CASCADE
);

CREATE INDEX session_history_compaction_turn_idx
    ON session_history_compaction (application_id, session_id, run_id);
