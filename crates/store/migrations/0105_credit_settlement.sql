CREATE FUNCTION unstarted_credit_hold(c credit_reservation) RETURNS boolean
LANGUAGE sql STABLE AS $$
    SELECT NOT c.per_call_accounting AND NOT EXISTS (
        SELECT FROM operator_model_call WHERE (application_id,run_id) = (c.application_id,c.run_id)
    ) AND NOT EXISTS (
        SELECT FROM credit_observation WHERE (application_id,tenant_id,run_id) =
            (c.application_id,c.tenant_id,c.run_id)
    );
$$;

CREATE OR REPLACE FUNCTION settle_credit_reservation(reservation credit_reservation, next_status text, charge bigint, overshoot numeric)
RETURNS void
LANGUAGE plpgsql AS $$
DECLARE
    next_revision bigint := reservation.revision + 1;
    hold_change bigint := 0;
    entry_kind text := next_status;
BEGIN
    -- Reviews already pending at upgrade can expire during maintenance
    -- or reconciliation. Both callers hold the budget and reservation locks.
    IF next_status = 'unresolved' AND reservation.status = 'pending'
       AND unstarted_credit_hold(reservation) THEN
        next_status := 'settled';
        charge := 0;
    END IF;
    IF reservation.status IN ('reserved', 'executing', 'pending') THEN
        hold_change := -reservation.max_charge;
        entry_kind := CASE next_status WHEN 'settled' THEN 'settle' WHEN 'released' THEN 'release'
                      ELSE 'unresolved' END;
    ELSE
        entry_kind := 'adjustment';
    END IF;


    UPDATE credit_reservation c
    SET status = next_status, committed = charge, observed_overshoot = overshoot,
        revision = next_revision, review_at = NULL,
        visible_until = COALESCE(c.visible_until, clock_timestamp() + credit_review_window())
    WHERE (c.application_id, c.tenant_id, c.run_id) =
          (reservation.application_id, reservation.tenant_id, reservation.run_id);

    INSERT INTO credit_entry (application_id, tenant_id, run_id, revision, kind, held_delta, committed_delta)
    VALUES (reservation.application_id, reservation.tenant_id, reservation.run_id, next_revision,
            entry_kind, hold_change, charge - reservation.committed);
END;
$$;

CREATE OR REPLACE FUNCTION close_credit_reservations(targets jsonb)
RETURNS void
LANGUAGE plpgsql AS $$
DECLARE
    candidate record;
    reservation credit_reservation;
    total record;
BEGIN
    FOR candidate IN
        SELECT c.application_id, c.tenant_id, c.period_start, c.run_id
        FROM jsonb_to_recordset(targets) AS target(application_id uuid, run_id uuid)
        JOIN credit_reservation c ON (c.application_id, c.run_id) = (target.application_id, target.run_id)
        WHERE c.status IN ('reserved', 'executing')
        ORDER BY c.application_id, c.tenant_id, c.period_start, c.run_id
    LOOP
        PERFORM 1 FROM credit_budget b
        WHERE (b.application_id, b.tenant_id, b.period_start) =
              (candidate.application_id, candidate.tenant_id, candidate.period_start) FOR NO KEY UPDATE;
        SELECT c.* INTO reservation FROM credit_reservation c
        WHERE (c.application_id, c.tenant_id, c.run_id) =
              (candidate.application_id, candidate.tenant_id, candidate.run_id) FOR NO KEY UPDATE;
        IF reservation.status = 'reserved' THEN
            PERFORM settle_credit_reservation(reservation, 'released', 0, 0);
        ELSIF reservation.status = 'executing' THEN
            -- Claiming binds the attempt before authorization. A refused
            -- authorization rolls back its call record and hold exchange.
            IF unstarted_credit_hold(reservation) THEN
                PERFORM settle_credit_reservation(reservation, 'settled', 0, 0);
                CONTINUE;
            END IF;
            SELECT * INTO total FROM credit_usage_total(reservation);
            IF total.complete THEN
                PERFORM settle_credit_reservation(reservation, 'settled',
                    least(total.credits, reservation.max_charge)::bigint,
                    greatest(total.credits - reservation.max_charge, 0));
            ELSE
                UPDATE credit_reservation c SET status = 'pending', revision = c.revision + 1,
                    review_at = clock_timestamp() + credit_review_window()
                WHERE (c.application_id, c.tenant_id, c.run_id) =
                      (reservation.application_id, reservation.tenant_id, reservation.run_id);
            END IF;
        END IF;
    END LOOP;
END;
$$;

-- The settlement function locks the matching slice and caps the charge.
-- Only its unspent balance changes here. Returning it to the enclosing
-- budget is the job of return_delegation_credit when the slice is closed.
CREATE OR REPLACE FUNCTION refund_delegation_call() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    UPDATE delegation_credit
    SET remaining = remaining + COALESCE(OLD.committed, OLD.held) - NEW.committed
    WHERE (application_id, run_id, delegation_id) = (NEW.application_id, NEW.run_id, NEW.delegation_id);
    RETURN NULL;
END;
$$;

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
        slice_left := NULL;
        IF call.delegation_id IS NOT NULL THEN
            SELECT remaining INTO slice_left FROM delegation_credit
            WHERE (application_id, run_id, delegation_id) = (app, target, call.delegation_id)
            FOR NO KEY UPDATE;
            available := COALESCE(slice_left, 0);
        END IF;
        actual := least(charge, previous + available)::bigint;
        IF slice_left IS NOT NULL THEN
            -- The tenant already holds the whole slice. Move the measured
            -- amount straight from held to committed, leaving the enclosing
            -- workflow untouched, even when its free balance is zero.
            released := released + actual - previous;
        ELSIF call.workflow_credit_id IS NOT NULL THEN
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
