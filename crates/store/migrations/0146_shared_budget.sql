-- The finite allocation and tenant hold track only funded units. Format 2
-- keeps the full provider measurement, including any unfunded excess, even
-- when the root has already reached zero. NULL means no measurement yet.
ALTER TABLE execution_charge ADD COLUMN measured_credit bigint,
    ADD COLUMN overshoot_paid bigint NOT NULL DEFAULT 0,
    ADD CONSTRAINT measured_credit_bounds CHECK (
        measured_credit >= 0 AND overshoot_paid BETWEEN 0 AND observed_overshoot
    ) NOT VALID;

-- A credit wait is reversible. stop_reason is reserved for terminal stops.
ALTER TABLE execution_root
    ADD COLUMN credit_blocked boolean NOT NULL DEFAULT false,
    ADD COLUMN credit_overshoot bigint NOT NULL DEFAULT 0,
    ADD CONSTRAINT shared_budget_bounds CHECK (
        credit_overshoot >= 0 AND (ledger_format=2 OR (NOT credit_blocked AND credit_overshoot=0))
    ) NOT VALID;

-- Preserve a partial grant's original outcome even after another grant wakes the tree.
ALTER TABLE run_resume ADD COLUMN waiting_on_credit boolean NOT NULL DEFAULT false;

-- A workflow driver has no run. Its amendment key belongs to the execution,
-- independent of the lifetime of any single attempt.
CREATE TABLE execution_resume (
    application_id uuid NOT NULL,
    root_id uuid NOT NULL,
    idempotency_key text NOT NULL,
    request jsonb NOT NULL,
    waiting_on_credit boolean NOT NULL DEFAULT false,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (application_id, root_id, idempotency_key),
    FOREIGN KEY (application_id, root_id) REFERENCES execution_root ON DELETE CASCADE
);
