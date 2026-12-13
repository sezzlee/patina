ALTER TABLE operator_model_call
    ADD COLUMN recovery_estimated_input_tokens bigint,
    ADD COLUMN recovery_estimated_output_tokens bigint;

CREATE TABLE model_call_credit (
    application_id uuid NOT NULL,
    run_id uuid NOT NULL,
    call_id uuid NOT NULL,
    tenant_id text NOT NULL,
    period_start date NOT NULL,
    allocation_revision bigint NOT NULL,
    held bigint NOT NULL CHECK (held >= 0),
    committed bigint CHECK (committed >= 0),
    estimated boolean NOT NULL DEFAULT false,
    search_credits_per_usd numeric NOT NULL CHECK (search_credits_per_usd >= 0),
    observed_overshoot numeric NOT NULL DEFAULT 0 CHECK (observed_overshoot >= 0),
    PRIMARY KEY (application_id, call_id),
    FOREIGN KEY (application_id, tenant_id, period_start)
        REFERENCES credit_budget (application_id, tenant_id, period_start),
    FOREIGN KEY (application_id, tenant_id, allocation_revision)
        REFERENCES credit_allocation (application_id, tenant_id, revision)
);

CREATE INDEX model_call_credit_run ON model_call_credit (application_id, run_id);

CREATE INDEX model_call_credit_open ON model_call_credit (application_id, run_id) WHERE committed IS NULL;

CREATE FUNCTION settle_run_model_call_credit(app uuid, target uuid, only_call uuid DEFAULT NULL)
RETURNS void LANGUAGE plpgsql AS $$
DECLARE
    terminal boolean;
    call record;
    charge numeric;
    actual bigint;
    released bigint;
    overshoot numeric;
    changed boolean := false;
BEGIN
    -- Take the run lock before reading either side of the transition. The run
    -- trigger reads operator calls without locking them, so a concurrent call
    -- update can wait here without blocking the terminal transaction.
    SELECT r.status IN ('succeeded', 'failed', 'cancelled', 'needs_attention') INTO terminal
    FROM run r WHERE (r.application_id, r.id) = (app, target)
    FOR NO KEY UPDATE;
    terminal := COALESCE(terminal, true);

    FOR call IN
        SELECT h.*, c.input_tokens IS NOT NULL AND c.output_tokens IS NOT NULL AS measured,
               COALESCE(c.input_tokens, c.recovery_estimated_input_tokens) AS input,
               COALESCE(c.output_tokens, c.recovery_estimated_output_tokens, 0) AS output,
               c.web_search_cost_usd, a.input_token_rate, a.output_token_rate
        FROM model_call_credit h
        JOIN operator_model_call c ON (c.application_id, c.id) = (h.application_id, h.call_id)
        JOIN credit_allocation a ON (a.application_id, a.tenant_id, a.revision) =
                                    (h.application_id, h.tenant_id, h.allocation_revision)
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
            charge := least(call.held, greatest(1, COALESCE(charge, call.held)));
        END IF;
        released := CASE WHEN call.committed IS NULL THEN call.held ELSE 0 END;
        SELECT least(charge, b.ceiling - b.committed - b.held + released + COALESCE(call.committed, 0))::bigint
        INTO actual FROM credit_budget b
        WHERE (b.application_id, b.tenant_id, b.period_start) = (app, call.tenant_id, call.period_start)
        FOR NO KEY UPDATE;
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

CREATE FUNCTION settle_terminal_model_call_credit() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    PERFORM settle_run_model_call_credit(NEW.application_id, NEW.id);
    IF OLD.status NOT IN ('succeeded', 'failed', 'cancelled', 'needs_attention') AND EXISTS (
        SELECT FROM model_call_credit h
        WHERE (h.application_id, h.run_id) = (NEW.application_id, NEW.id) AND h.committed IS NULL
    ) THEN
        -- A held call still in flight has moved from executing to pending.
        UPDATE credit_reservation r SET revision = r.revision + 1
        WHERE (r.application_id, r.run_id) = (NEW.application_id, NEW.id);
    END IF;
    RETURN NULL;
END;
$$;

CREATE TRIGGER settle_terminal_model_call_credit
AFTER UPDATE OF status ON run FOR EACH ROW
WHEN (NEW.status IN ('succeeded', 'failed', 'cancelled', 'needs_attention')
      AND OLD.status IS DISTINCT FROM NEW.status)
EXECUTE FUNCTION settle_terminal_model_call_credit();

CREATE FUNCTION settle_finished_model_call_credit() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF EXISTS (SELECT FROM model_call_credit h
               WHERE (h.application_id, h.call_id) = (NEW.application_id, NEW.id)) THEN
        PERFORM settle_run_model_call_credit(NEW.application_id, NEW.run_id, NEW.id);
    END IF;
    RETURN NULL;
END;
$$;

CREATE TRIGGER settle_finished_model_call_credit
AFTER UPDATE OF finished_at, input_tokens, output_tokens ON operator_model_call FOR EACH ROW
WHEN (NEW.finished_at IS NOT NULL
      AND (OLD.finished_at IS NULL OR OLD.input_tokens IS NULL OR OLD.output_tokens IS NULL))
EXECUTE FUNCTION settle_finished_model_call_credit();
