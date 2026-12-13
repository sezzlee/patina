ALTER TABLE run
    ADD COLUMN messages_closed_at timestamptz;

CREATE TABLE run_message (
    application_id uuid NOT NULL,
    run_id uuid NOT NULL,
    id uuid NOT NULL,

    sequence integer NOT NULL,
    sender_kind text NOT NULL,
    sender_id uuid NOT NULL,

    idempotency_key text NOT NULL,
    request_digest bytea NOT NULL,

    body text NOT NULL,
    accepted_at timestamptz NOT NULL DEFAULT clock_timestamp(),

    applied_step bigint,
    applied_ledger_sequence bigint,
    applied_fence integer,
    applied_at timestamptz,

    PRIMARY KEY (application_id, run_id, id),

    UNIQUE (application_id, run_id, sequence),

    UNIQUE (
        application_id,
        run_id,
        sender_kind,
        sender_id,
        idempotency_key
    ),

    FOREIGN KEY (application_id, run_id)
        REFERENCES run (application_id, id)
        ON DELETE CASCADE,

    CHECK (sequence > 0),

    CHECK (sender_kind IN ('application', 'agent')),

    CHECK (
        sender_kind <> 'application'
        OR sender_id = application_id
    ),

    CHECK (
        octet_length(idempotency_key) BETWEEN 1 AND 255
        AND idempotency_key ~ '^[!-~]+$'
    ),

    CHECK (octet_length(request_digest) = 32),

    CHECK (octet_length(body) BETWEEN 1 AND 8192),

    CHECK (
        (
            applied_step IS NULL
            AND applied_ledger_sequence IS NULL
            AND applied_fence IS NULL
            AND applied_at IS NULL
        )
        OR
        (
            applied_step IS NOT NULL
            AND applied_step > 0
            AND applied_ledger_sequence IS NOT NULL
            AND applied_ledger_sequence > 0
            AND applied_fence IS NOT NULL
            AND applied_fence > 0
            AND applied_at IS NOT NULL
        )
    )
);

CREATE INDEX run_message_pending
    ON run_message (application_id, run_id, sequence)
    WHERE applied_at IS NULL;

CREATE FUNCTION clear_terminal_run_messages() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    DELETE FROM run_message WHERE (application_id, run_id) = (NEW.application_id, NEW.id);
    RETURN NEW;
END;
$$;

CREATE TRIGGER run_clear_terminal_messages
AFTER UPDATE OF status ON run FOR EACH ROW
WHEN (NEW.status IN ('succeeded', 'failed', 'cancelled')
      AND OLD.status IS DISTINCT FROM NEW.status)
EXECUTE FUNCTION clear_terminal_run_messages();
