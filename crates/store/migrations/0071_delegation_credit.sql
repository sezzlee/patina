CREATE TABLE delegation_credit (
    application_id uuid NOT NULL,
    run_id uuid NOT NULL,
    fence integer NOT NULL,
    delegation_id uuid NOT NULL,
    tenant_id text NOT NULL,
    period_start date NOT NULL,
    workflow_id uuid,
    ceiling bigint NOT NULL CHECK (ceiling > 0),
    remaining bigint NOT NULL CHECK (remaining BETWEEN 0 AND ceiling),
    PRIMARY KEY (application_id, run_id),
    FOREIGN KEY (application_id, tenant_id, period_start)
        REFERENCES credit_budget (application_id, tenant_id, period_start)
);

ALTER TABLE model_call_credit ADD COLUMN delegation_id uuid;

CREATE FUNCTION refund_delegation_call() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    refund bigint := COALESCE(OLD.committed, OLD.held) - NEW.committed;
    slice delegation_credit;
BEGIN
    SELECT * INTO slice FROM delegation_credit
    WHERE (application_id, run_id, delegation_id) = (NEW.application_id, NEW.run_id, NEW.delegation_id)
    FOR NO KEY UPDATE;
    IF NOT FOUND THEN RETURN NULL; END IF;
    refund := greatest(refund, -slice.remaining);
    UPDATE delegation_credit SET remaining = remaining + refund
    WHERE (application_id, run_id) = (slice.application_id, slice.run_id);
    UPDATE workflow_credit_reservation SET remaining = remaining - refund
    WHERE (application_id, workflow_id) = (slice.application_id, slice.workflow_id) AND NOT closed;
    IF NOT FOUND THEN
        UPDATE credit_budget SET held = held + refund
        WHERE (application_id, tenant_id, period_start) = (slice.application_id, slice.tenant_id, slice.period_start);
    END IF;
    RETURN NULL;
END;
$$;

CREATE TRIGGER refund_delegation_call AFTER UPDATE OF committed ON model_call_credit FOR EACH ROW
WHEN (NEW.delegation_id IS NOT NULL AND NEW.committed IS DISTINCT FROM COALESCE(OLD.committed, OLD.held))
EXECUTE FUNCTION refund_delegation_call();

CREATE FUNCTION return_delegation_credit() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    PERFORM 1 FROM credit_budget WHERE (application_id, tenant_id, period_start) =
        (OLD.application_id, OLD.tenant_id, OLD.period_start) FOR NO KEY UPDATE;
    UPDATE workflow_credit_reservation SET remaining = remaining + OLD.remaining
    WHERE (application_id, workflow_id) = (OLD.application_id, OLD.workflow_id) AND NOT closed;
    IF NOT FOUND THEN
        UPDATE credit_budget SET held = held - OLD.remaining
        WHERE (application_id, tenant_id, period_start) = (OLD.application_id, OLD.tenant_id, OLD.period_start);
    END IF;
    RETURN NULL;
END;
$$;

CREATE TRIGGER return_delegation_credit AFTER DELETE ON delegation_credit FOR EACH ROW
EXECUTE FUNCTION return_delegation_credit();

CREATE FUNCTION release_abandoned_delegation() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    DELETE FROM delegation_credit WHERE (application_id, run_id, fence) = (OLD.application_id, OLD.id, OLD.fence);
    RETURN NULL;
END;
$$;

CREATE TRIGGER release_abandoned_delegation AFTER UPDATE OF status, fence ON run FOR EACH ROW
WHEN (OLD.status = 'running' AND (NEW.status <> 'running' OR NEW.fence <> OLD.fence))
EXECUTE FUNCTION release_abandoned_delegation();

CREATE OR REPLACE FUNCTION settle_run_model_call_credit(app uuid, target uuid, only_call uuid DEFAULT NULL)
RETURNS void LANGUAGE plpgsql AS $$
DECLARE
    terminal boolean;
    call record;
    charge numeric;
    actual bigint;
    released bigint;
    overshoot numeric;
    changed boolean := false;
    available bigint;
    previous bigint;
    root workflow_credit_reservation;
    slice_left bigint;
BEGIN
    -- Take the run lock before reading either side of the transition. The run
    -- trigger reads operator calls without locking them, so a concurrent call
    -- update can wait here without blocking the terminal transaction.
    SELECT r.status IN ('succeeded', 'failed', 'cancelled', 'needs_attention') INTO terminal
    FROM run r WHERE (r.application_id, r.id) = (app, target) FOR NO KEY UPDATE;
    terminal := COALESCE(terminal, true);

    FOR call IN
        SELECT h.*, c.input_tokens IS NOT NULL AND c.output_tokens IS NOT NULL AS measured,
               COALESCE(c.input_tokens, c.recovery_estimated_input_tokens) AS input,
               COALESCE(c.output_tokens, c.recovery_estimated_output_tokens, 0) AS output,
               c.web_search_cost_usd, a.input_token_rate, a.output_token_rate, r.workflow_credit_id
        FROM model_call_credit h
        JOIN operator_model_call c ON (c.application_id, c.id) = (h.application_id, h.call_id)
        JOIN credit_allocation a ON (a.application_id, a.tenant_id, a.revision) =
                                    (h.application_id, h.tenant_id, h.allocation_revision)
        LEFT JOIN credit_reservation r ON (r.application_id, r.run_id) = (h.application_id, h.run_id)
        WHERE (h.application_id, h.run_id) = (app, target)
          AND (only_call IS NULL OR h.call_id = only_call) AND c.finished_at IS NOT NULL
          AND (h.committed IS NULL OR h.estimated)
          AND ((terminal AND h.committed IS NULL) OR
               (c.input_tokens IS NOT NULL AND c.output_tokens IS NOT NULL))
        ORDER BY h.tenant_id, h.period_start, h.call_id
    LOOP
        charge := call.input::numeric * call.input_token_rate + call.output::numeric * call.output_token_rate
                  + ceiling(COALESCE(call.web_search_cost_usd, 0) * call.search_credits_per_usd);
        IF NOT call.measured THEN
            charge := CASE WHEN call.workflow_credit_id IS NOT NULL THEN call.held
                ELSE least(call.held, greatest(1, COALESCE(charge, call.held))) END;
        END IF;
        previous := COALESCE(call.committed, call.held);
        released := CASE WHEN call.committed IS NULL THEN call.held ELSE 0 END;
        SELECT b.ceiling - b.committed - b.held INTO available FROM credit_budget b
        WHERE (b.application_id, b.tenant_id, b.period_start) = (app, call.tenant_id, call.period_start)
        FOR NO KEY UPDATE;
        IF call.workflow_credit_id IS NOT NULL THEN
            SELECT * INTO root FROM workflow_credit_reservation
            WHERE (application_id, workflow_id, tenant_id) = (app, call.workflow_credit_id, call.tenant_id)
            FOR NO KEY UPDATE;
            available := CASE WHEN NOT root.closed THEN root.remaining
                              ELSE least(available, coalesce(root.remaining, 0)) END;
        END IF;
        -- A delegated call never draws more than its slice has left; once the
        -- slice is released, a late correction cannot raise the charge.
        IF call.delegation_id IS NOT NULL THEN
            SELECT remaining INTO slice_left FROM delegation_credit
            WHERE (application_id, run_id, delegation_id) = (app, target, call.delegation_id)
            FOR NO KEY UPDATE;
            available := least(available, COALESCE(slice_left, 0));
        END IF;
        actual := least(charge, previous + available)::bigint;
        IF call.workflow_credit_id IS NOT NULL THEN
            UPDATE workflow_credit_reservation SET remaining = remaining + previous - actual
            WHERE (application_id, workflow_id) = (app, call.workflow_credit_id);
            IF NOT root.closed THEN released := released + actual - previous; END IF;
        END IF;
        UPDATE credit_budget b
        SET held = b.held - released, committed = b.committed + actual - COALESCE(call.committed, 0)
        WHERE (b.application_id, b.tenant_id, b.period_start) = (app, call.tenant_id, call.period_start);
        overshoot := greatest(charge - call.held, 0);
        UPDATE model_call_credit h
        SET committed = actual, estimated = NOT call.measured, observed_overshoot = overshoot
        WHERE (h.application_id, h.call_id) = (app, call.call_id);
        changed := changed OR call.committed IS DISTINCT FROM actual OR call.observed_overshoot <> overshoot;
    END LOOP;
    IF changed THEN
        UPDATE credit_reservation r SET revision = r.revision + 1
        WHERE (r.application_id, r.run_id) = (app, target);
    END IF;
END;
$$;
