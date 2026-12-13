ALTER TABLE application ADD COLUMN workflow_credit_limit bigint,
    ADD CONSTRAINT application_workflow_credit_limit CHECK (workflow_credit_limit BETWEEN 1 AND 1000000000000) NOT VALID;

CREATE TABLE workflow_credit_reservation (
    application_id uuid NOT NULL,
    workflow_id uuid NOT NULL,
    tenant_id text NOT NULL,
    period_start date NOT NULL,
    ceiling bigint NOT NULL CHECK (ceiling > 0),
    remaining bigint NOT NULL CHECK (remaining BETWEEN 0 AND ceiling),
    closed boolean NOT NULL DEFAULT false,
    PRIMARY KEY (application_id, workflow_id),
    FOREIGN KEY (application_id, workflow_id) REFERENCES workflow (application_id, id) ON DELETE CASCADE,
    FOREIGN KEY (application_id, tenant_id, period_start) REFERENCES credit_budget (application_id, tenant_id, period_start)
);

ALTER TABLE credit_reservation ADD COLUMN workflow_credit_id uuid;
ALTER TABLE workflow_invocation ADD COLUMN elapsed_ms bigint, ADD COLUMN cost_microusd bigint;

CREATE FUNCTION close_workflow_credit() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    root workflow_credit_reservation;
BEGIN
    SELECT * INTO root FROM workflow_credit_reservation
    WHERE (application_id, workflow_id) = (NEW.application_id, NEW.id);
    IF NOT FOUND THEN RETURN NULL; END IF;
    PERFORM 1 FROM credit_budget WHERE (application_id, tenant_id, period_start) =
        (root.application_id, root.tenant_id, root.period_start) FOR NO KEY UPDATE;
    UPDATE workflow_credit_reservation SET closed = true
    WHERE (application_id, workflow_id) = (NEW.application_id, NEW.id) AND NOT closed RETURNING * INTO root;
    IF FOUND THEN
        UPDATE credit_budget SET held = held - root.remaining
        WHERE (application_id, tenant_id, period_start) = (root.application_id, root.tenant_id, root.period_start);
    END IF;
    RETURN NULL;
END;
$$;

CREATE TRIGGER close_workflow_credit AFTER UPDATE OF status ON workflow FOR EACH ROW
WHEN (OLD.status = 'running' AND NEW.status <> 'running') EXECUTE FUNCTION close_workflow_credit();

CREATE FUNCTION transfer_workflow_credit() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    delta bigint := NEW.held_delta + NEW.committed_delta;
    parent_id uuid;
    root workflow_credit_reservation;
BEGIN
    SELECT workflow_credit_id INTO parent_id FROM credit_reservation
    WHERE (application_id, tenant_id, run_id) = (NEW.application_id, NEW.tenant_id, NEW.run_id);
    IF parent_id IS NULL THEN RETURN NEW; END IF;
    UPDATE workflow_credit_reservation SET remaining = remaining - delta
    WHERE (application_id, tenant_id, workflow_id) = (NEW.application_id, NEW.tenant_id, parent_id)
    RETURNING * INTO root;
    IF FOUND AND NOT root.closed THEN
        UPDATE credit_budget SET held = held - delta
        WHERE (application_id, tenant_id, period_start) = (root.application_id, root.tenant_id, root.period_start);
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER workflow_credit_debit BEFORE INSERT ON credit_entry FOR EACH ROW
WHEN (NEW.held_delta + NEW.committed_delta > 0) EXECUTE FUNCTION transfer_workflow_credit();
CREATE TRIGGER workflow_credit_refund AFTER INSERT ON credit_entry FOR EACH ROW
WHEN (NEW.held_delta + NEW.committed_delta < 0) EXECUTE FUNCTION transfer_workflow_credit();

CREATE FUNCTION settle_unstarted_workflow_attempt() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    reservation credit_reservation;
BEGIN
    SELECT * INTO reservation FROM credit_reservation c
    WHERE (c.application_id, c.run_id, c.workflow_credit_id) = (NEW.application_id, NEW.id, NEW.workflow_id)
      AND c.status = 'executing' AND NOT c.per_call_accounting
      AND EXISTS (SELECT FROM run_control rc WHERE (rc.application_id, rc.run_id, rc.kind) =
                  (NEW.application_id, NEW.id, 'credit_allowance_exhausted'))
      AND NOT EXISTS (SELECT FROM operator_model_call mc WHERE (mc.application_id, mc.run_id) =
                      (NEW.application_id, NEW.id))
      AND NOT EXISTS (SELECT FROM credit_observation obs WHERE (obs.application_id, obs.tenant_id, obs.run_id) =
                      (c.application_id, c.tenant_id, c.run_id));
    IF FOUND THEN
        PERFORM 1 FROM credit_budget WHERE (application_id, tenant_id, period_start) =
            (reservation.application_id, reservation.tenant_id, reservation.period_start) FOR NO KEY UPDATE;
        PERFORM settle_credit_reservation(reservation, 'settled', 0, 0);
    END IF;
    RETURN NULL;
END;
$$;

CREATE TRIGGER settle_unstarted_workflow_attempt AFTER UPDATE OF status ON run FOR EACH ROW
WHEN (NEW.workflow_id IS NOT NULL AND OLD.status = 'running' AND NEW.status = 'failed')
EXECUTE FUNCTION settle_unstarted_workflow_attempt();

CREATE UNIQUE INDEX workflow_anomaly_once ON workflow_event
    (application_id, workflow_id, (payload->>'kind'), (coalesce(payload->>'path', '')))
    WHERE type = 'anomaly.detected';
CREATE INDEX workflow_invocation_digest ON workflow_invocation (application_id, workflow_id, request_digest, ordinal);
CREATE INDEX workflow_active_invocation ON workflow_invocation (application_id, workflow_id, run_id) WHERE status='running';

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
