CREATE TABLE operator_model_price (
    id uuid PRIMARY KEY DEFAULT uuidv7(),
    provider text NOT NULL,
    model text NOT NULL,
    effective_from timestamptz NOT NULL,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    uncached_input numeric(18, 9) NOT NULL CHECK (uncached_input >= 0),
    cache_read numeric(18, 9) NOT NULL CHECK (cache_read >= 0),
    cache_write numeric(18, 9) NOT NULL CHECK (cache_write >= 0),
    output numeric(18, 9) NOT NULL CHECK (output >= 0),
    reasoning numeric(18, 9) CHECK (reasoning >= 0),
    UNIQUE (provider, model, effective_from)
);

-- Accounting dimensions survive execution and credential retention.
CREATE TABLE operator_model_call (
    id uuid PRIMARY KEY DEFAULT uuidv7(),
    application_id uuid NOT NULL,
    tenant_id text NOT NULL,
    run_id uuid NOT NULL,
    attempt_id uuid NOT NULL,
    started_at timestamptz NOT NULL,
    finished_at timestamptz,
    provider text NOT NULL,
    model text NOT NULL,
    credential_kind text NOT NULL CHECK (credential_kind IN ('api_key', 'subscription')),
    credential_id uuid,
    credential_name text,
    input_tokens bigint CHECK (input_tokens >= 0),
    cache_read_tokens bigint CHECK (cache_read_tokens >= 0),
    cache_write_tokens bigint CHECK (cache_write_tokens >= 0),
    output_tokens bigint CHECK (output_tokens >= 0),
    reasoning_tokens bigint CHECK (reasoning_tokens >= 0),
    price_revision_id uuid REFERENCES operator_model_price (id),
    cost_usd numeric(44, 15) CHECK (cost_usd >= 0),
    CHECK (cost_usd IS NULL OR (price_revision_id IS NOT NULL AND finished_at IS NOT NULL)),
    CHECK (credential_kind <> 'subscription' OR (price_revision_id IS NULL AND cost_usd IS NULL))
);

CREATE INDEX operator_model_call_period_idx ON operator_model_call (started_at);
CREATE INDEX operator_model_call_application_period_idx ON operator_model_call (application_id, started_at);
CREATE INDEX operator_model_call_credential_period_idx ON operator_model_call (credential_id, started_at);
CREATE INDEX operator_model_call_run_idx ON operator_model_call (run_id, started_at, id);

CREATE TABLE operator_subscription_fee (
    id uuid PRIMARY KEY DEFAULT uuidv7(),
    account_id uuid NOT NULL,
    account_name text NOT NULL,
    effective_month date NOT NULL CHECK (extract(day FROM effective_month) = 1),
    monthly_fee_usd numeric(18, 9) NOT NULL CHECK (monthly_fee_usd >= 0),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE (account_id, effective_month)
);
