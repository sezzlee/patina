CREATE TABLE operator_reported_usage (
    id uuid PRIMARY KEY DEFAULT uuidv7(),
    application_id uuid NOT NULL REFERENCES application (id),
    idempotency_key text NOT NULL,
    request_digest bytea NOT NULL CHECK (octet_length(request_digest) = 32),
    service text NOT NULL CHECK (service ~ '^[a-z0-9._-]{1,64}$'),
    quantity bigint NOT NULL CHECK (quantity BETWEEN 1 AND 9007199254740991),
    unit text NOT NULL CHECK (unit ~ '^[a-z0-9._-]{1,64}$'),
    cost_usd numeric(15, 9) NOT NULL CHECK (cost_usd >= 0 AND cost_usd < 1000000),
    occurred_at timestamptz NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    feature text,
    tags jsonb,
    run_id uuid,
    session_id uuid,
    UNIQUE (application_id, idempotency_key)
);

CREATE INDEX operator_reported_usage_application_period_idx
    ON operator_reported_usage (application_id, occurred_at);
CREATE INDEX operator_reported_usage_period_idx ON operator_reported_usage (occurred_at);
CREATE INDEX operator_reported_usage_run_idx
    ON operator_reported_usage (run_id, application_id) WHERE run_id IS NOT NULL;
CREATE INDEX operator_reported_usage_session_idx
    ON operator_reported_usage (session_id, application_id) WHERE session_id IS NOT NULL;
