CREATE TABLE provider_limit_scope (
    id uuid PRIMARY KEY DEFAULT uuidv7(),
    max_concurrent integer CHECK (max_concurrent >= 0),
    cooldown_until timestamptz,
    cooldown_reason text,
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE provider_credential_limit (
    scope_id uuid PRIMARY KEY REFERENCES provider_limit_scope (id),
    shared_scope_id uuid REFERENCES provider_limit_scope (id),
    provider_key_id uuid REFERENCES provider_key (id) ON DELETE CASCADE,
    subscription_account_id uuid REFERENCES subscription_account (id) ON DELETE CASCADE,
    CHECK (num_nonnulls(provider_key_id, subscription_account_id) = 1),
    CHECK (scope_id <> shared_scope_id)
);

CREATE UNIQUE INDEX provider_credential_limit_key
    ON provider_credential_limit (provider_key_id) WHERE provider_key_id IS NOT NULL;
CREATE UNIQUE INDEX provider_credential_limit_subscription
    ON provider_credential_limit (subscription_account_id) WHERE subscription_account_id IS NOT NULL;
CREATE INDEX provider_credential_limit_shared
    ON provider_credential_limit (shared_scope_id) WHERE shared_scope_id IS NOT NULL;

WITH credentials AS MATERIALIZED (
    SELECT uuidv7() AS scope_id, id AS provider_key_id, NULL::uuid AS subscription_account_id
    FROM provider_key
    UNION ALL
    SELECT uuidv7(), NULL::uuid, id FROM subscription_account
), scopes AS (
    INSERT INTO provider_limit_scope (id)
    SELECT scope_id FROM credentials RETURNING id
)
INSERT INTO provider_credential_limit (scope_id, provider_key_id, subscription_account_id)
SELECT c.scope_id, c.provider_key_id, c.subscription_account_id
FROM credentials c JOIN scopes s ON s.id = c.scope_id;

CREATE TABLE provider_run_permit (
    scope_id uuid NOT NULL REFERENCES provider_limit_scope (id),
    application_id uuid NOT NULL,
    run_id uuid NOT NULL,
    fence integer NOT NULL,
    acquired_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (scope_id, application_id, run_id, fence),
    FOREIGN KEY (application_id, run_id) REFERENCES run (application_id, id) ON DELETE CASCADE
);

CREATE INDEX provider_run_permit_run ON provider_run_permit (application_id, run_id, fence);

ALTER TABLE attempt
    ADD COLUMN provider_key_id uuid REFERENCES provider_key (id) ON DELETE SET NULL,
    ADD COLUMN subscription_account_id uuid REFERENCES subscription_account (id) ON DELETE SET NULL,
    ADD CONSTRAINT attempt_at_most_one_provider_credential
        CHECK (num_nonnulls(provider_key_id, subscription_account_id) <= 1);

CREATE INDEX attempt_provider_key ON attempt (provider_key_id) WHERE provider_key_id IS NOT NULL;
CREATE INDEX attempt_subscription_account ON attempt (subscription_account_id)
    WHERE subscription_account_id IS NOT NULL;
