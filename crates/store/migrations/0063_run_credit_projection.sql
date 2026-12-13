ALTER TABLE credit_reservation ADD COLUMN per_call_accounting boolean NOT NULL DEFAULT false;

CREATE FUNCTION project_run_credit(reservation credit_reservation)
RETURNS TABLE (
    status text, held bigint, committed bigint, review_at timestamptz, period_start date,
    allocation_revision bigint, observed_overshoot numeric
)
LANGUAGE sql STABLE STRICT AS $$
    WITH holds AS MATERIALIZED (
        SELECT h.period_start, h.allocation_revision, h.held, h.committed, h.observed_overshoot
        FROM model_call_credit h
        WHERE (reservation).per_call_accounting
          AND (h.application_id, h.tenant_id, h.run_id) =
              ((reservation).application_id, (reservation).tenant_id, (reservation).run_id)
    ), totals AS (
        SELECT sum(h.held) FILTER (WHERE h.committed IS NULL) AS held,
               sum(h.committed) AS committed, sum(h.observed_overshoot) AS overshoot,
               min(h.period_start) FILTER (WHERE h.committed IS NULL) AS open_period
        FROM holds h
    )
    SELECT CASE
             WHEN t.open_period IS NULL THEN (reservation).status
             WHEN r.status NOT IN ('succeeded', 'failed', 'cancelled', 'needs_attention') THEN 'executing'
             ELSE 'pending' END,
           CASE WHEN (reservation).per_call_accounting
                THEN least(9223372036854775807, COALESCE(t.held, 0))::bigint
                ELSE (reservation).max_charge END,
           least(9223372036854775807, (reservation).committed + COALESCE(t.committed, 0))::bigint,
           CASE WHEN t.open_period IS NOT NULL
                  AND (r.status IS NULL OR r.status IN ('succeeded', 'failed', 'cancelled', 'needs_attention'))
                THEN (t.open_period + interval '1 month') AT TIME ZONE 'UTC'
                ELSE (reservation).review_at END,
           COALESCE(latest.period_start, (reservation).period_start),
           COALESCE(latest.allocation_revision, (reservation).allocation_revision),
           (reservation).observed_overshoot + COALESCE(t.overshoot, 0)
    FROM totals t
    LEFT JOIN run r ON (r.application_id, r.id) = ((reservation).application_id, (reservation).run_id)
    LEFT JOIN LATERAL (
        SELECT h.period_start, h.allocation_revision FROM holds h
        ORDER BY h.period_start DESC, h.allocation_revision DESC LIMIT 1
    ) latest ON true
$$;

CREATE OR REPLACE FUNCTION public.record_credit_usage(app uuid, tenant text, target_run uuid, target_attempt uuid, expected_revision bigint, report_basis text, report_epoch bigint, source_seq bigint, has_source_seq boolean, input_tokens bigint, output_tokens bigint, report_complete boolean, reconcile boolean) RETURNS text
    LANGUAGE plpgsql
    AS $$
DECLARE
    reservation credit_reservation;
    budget credit_budget;
    policy credit_allocation;
    parent work_credit_reservation;
    prior credit_observation;
    latest credit_observation;
    priced numeric;
    total record;
    charge bigint;
    correction bigint;
    overshoot numeric;
    stale_cumulative boolean := false;
BEGIN
    SELECT r.* INTO reservation FROM credit_reservation r
    WHERE r.application_id = app AND r.run_id = target_run AND (tenant IS NULL OR r.tenant_id = tenant);
    IF NOT FOUND THEN
        RETURN CASE WHEN reconcile THEN 'not_found' ELSE 'legacy' END;
    END IF;

    IF reservation.per_call_accounting AND NOT reconcile THEN
        -- Usage still belongs on the run and its event stream.
        RETURN 'legacy';
    END IF;

    SELECT b.* INTO budget FROM credit_budget b
    WHERE (b.application_id, b.tenant_id, b.period_start) = (app, reservation.tenant_id, reservation.period_start)
    FOR NO KEY UPDATE;
    SELECT r.* INTO reservation FROM credit_reservation r
    WHERE (r.application_id, r.tenant_id, r.run_id) = (app, budget.tenant_id, target_run)
    FOR NO KEY UPDATE;

    IF reconcile THEN
        IF reservation.session_id IS NULL OR reservation.attempt_id IS DISTINCT FROM target_attempt
           OR reservation.visible_until <= clock_timestamp()
           OR (reservation.work_id IS NOT NULL AND NOT work_payload_visible(app, reservation.work_id)) THEN
            RETURN 'not_found';
        END IF;
        -- Attempt evidence has no call id or price snapshot to match a per-call charge.
        IF reservation.per_call_accounting OR reservation.allocation_revision <> expected_revision
           OR reservation.status NOT IN ('pending', 'settled', 'unresolved') THEN
            RETURN 'conflict';
        END IF;
    ELSIF reservation.per_call_accounting THEN
        RETURN 'legacy';
    ELSIF reservation.status <> 'executing' THEN
        RETURN 'conflict';
    END IF;

    IF report_basis = 'request_delta' AND source_seq = 0 THEN
        RETURN 'conflict';
    END IF;

    IF reconcile AND reservation.status = 'pending' AND reservation.review_at <= clock_timestamp() THEN
        PERFORM settle_credit_reservation(reservation, 'unresolved',
            reservation.max_charge, reservation.observed_overshoot);
        SELECT r.* INTO reservation FROM credit_reservation r
        WHERE (r.application_id, r.tenant_id, r.run_id) = (app, budget.tenant_id, target_run);
    END IF;

    SELECT a.* INTO policy FROM credit_allocation a
    WHERE (a.application_id, a.tenant_id, a.revision) = (app, reservation.tenant_id, reservation.allocation_revision);
    priced := COALESCE(input_tokens, 0)::numeric * policy.input_token_rate
            + COALESCE(output_tokens, 0)::numeric * policy.output_token_rate;

    SELECT o.* INTO prior FROM credit_observation o
    WHERE (o.application_id, o.tenant_id, o.run_id) = (app, reservation.tenant_id, target_run)
      AND o.basis = report_basis AND o.epoch = report_epoch AND o.sequenced = has_source_seq AND o.source_sequence = source_seq;
    IF FOUND THEN
        IF prior.input_tokens IS NOT DISTINCT FROM record_credit_usage.input_tokens
           AND prior.output_tokens IS NOT DISTINCT FROM record_credit_usage.output_tokens
           AND prior.complete = report_complete THEN
            RETURN 'replayed';
        END IF;
        IF prior.complete OR report_complete IS DISTINCT FROM true THEN
            RETURN 'conflict';
        END IF;
    END IF;
    SELECT o.* INTO latest FROM credit_observation o
    WHERE (o.application_id, o.tenant_id, o.run_id) = (app, reservation.tenant_id, target_run)
      AND o.basis <> 'adjustment'
    ORDER BY o.basis, o.epoch DESC, o.sequenced DESC, o.source_sequence DESC LIMIT 1;
    IF report_basis = 'adjustment' THEN
        IF NOT FOUND OR NOT reconcile THEN
            RETURN 'conflict';
        END IF;
    ELSIF FOUND THEN
        IF latest.basis <> report_basis THEN
            RETURN 'conflict';
        END IF;
        stale_cumulative := report_basis <> 'request_delta' AND
           (report_epoch, has_source_seq, source_seq) < (latest.epoch, latest.sequenced, latest.source_sequence);
    END IF;

    INSERT INTO credit_observation (
        application_id, tenant_id, run_id, basis, epoch, sequenced, source_sequence,
        input_tokens, output_tokens, priced_credits, complete
    ) VALUES (app, reservation.tenant_id, target_run, report_basis, report_epoch, has_source_seq,
              source_seq, input_tokens, output_tokens, priced, report_complete)
    ON CONFLICT (application_id, tenant_id, run_id, basis, epoch, sequenced, source_sequence)
    DO UPDATE SET input_tokens = EXCLUDED.input_tokens, output_tokens = EXCLUDED.output_tokens,
        priced_credits = EXCLUDED.priced_credits, complete = EXCLUDED.complete;
    IF stale_cumulative THEN
        RETURN 'replayed';
    END IF;
    SELECT * INTO total FROM credit_usage_total(reservation);
    charge := greatest(least(total.credits, reservation.max_charge), 0)::bigint;
    overshoot := greatest(total.credits - reservation.max_charge, 0);
    correction := charge - reservation.committed;

    IF reservation.work_id IS NOT NULL THEN
        SELECT p.* INTO STRICT parent FROM work_credit_reservation p
        WHERE (p.application_id, p.work_id) = (app, reservation.work_id);
    END IF;
    IF total.credits < 0 OR (total.complete AND reservation.status IN ('settled', 'unresolved')
       AND ((parent.work_id IS NOT NULL AND parent.liability + correction > parent.cap)
         OR ((parent.work_id IS NULL OR parent.closed) AND budget.committed + budget.held + correction > budget.ceiling))) THEN
        IF prior.run_id IS NULL THEN
            DELETE FROM credit_observation o
            WHERE (o.application_id, o.tenant_id, o.run_id, o.basis, o.epoch, o.sequenced, o.source_sequence) =
                  (app, reservation.tenant_id, target_run, report_basis, report_epoch, has_source_seq, source_seq);
        ELSE
            UPDATE credit_observation o SET input_tokens = prior.input_tokens,
                output_tokens = prior.output_tokens, priced_credits = prior.priced_credits, complete = prior.complete
            WHERE (o.application_id, o.tenant_id, o.run_id, o.basis, o.epoch, o.sequenced, o.source_sequence) =
                  (app, reservation.tenant_id, target_run, report_basis, report_epoch, has_source_seq, source_seq);
        END IF;
        RETURN 'conflict';
    END IF;
    IF reservation.status IN ('settled', 'unresolved') AND NOT total.complete THEN
        RETURN 'applied';
    END IF;
    IF total.complete AND reservation.status IN ('pending', 'settled', 'unresolved') THEN
        PERFORM settle_credit_reservation(reservation, 'settled', charge, overshoot);
    ELSIF reservation.observed_overshoot <> overshoot THEN
        UPDATE credit_reservation r SET observed_overshoot = overshoot, revision = r.revision + 1
        WHERE (r.application_id, r.tenant_id, r.run_id) = (app, reservation.tenant_id, target_run);
    END IF;
    RETURN 'applied';
END;
$$;

CREATE OR REPLACE FUNCTION public.capture_run_settlement(app uuid, target uuid, backfill boolean DEFAULT false) RETURNS void
    LANGUAGE sql
    AS $$
  WITH tracked AS (
    SELECT c, p.status AS accounting_status, p.held, p.committed, p.review_at,
      p.period_start, p.allocation_revision, p.observed_overshoot, COALESCE(c.tenant_id, s.tenant_id) AS tenant_id,
      COALESCE(c.actor_id, s.actor_id) AS actor_id,
      COALESCE(c.session_id, s.id) AS session_id,
      COALESCE(c.work_id, r.work_id) AS work_id,
      a.declared_provider_overshoot,
      CASE WHEN r.status IN ('succeeded', 'failed', 'cancelled', 'needs_attention') THEN r.status::text END AS terminal,
      CASE WHEN r.status IN ('succeeded', 'failed', 'cancelled', 'needs_attention')
        AND (r.input_tokens IS NOT NULL OR r.output_tokens IS NOT NULL OR r.usage_observation IS NOT NULL)
        THEN CASE WHEN r.usage_observation IS NULL THEN '{}'::jsonb
                    ELSE jsonb_build_object('observation', r.usage_observation) END
          || jsonb_build_object('inputTokens', r.input_tokens, 'outputTokens', r.output_tokens) END AS usage,
      CASE WHEN NOT c.per_call_accounting AND c.status IN ('pending', 'settled', 'unresolved') THEN settlement_credit_evidence(c) END AS evidence,
      CASE WHEN NOT c.per_call_accounting AND c.status IN ('pending', 'settled', 'unresolved') THEN settlement_usage_key(c) END AS evidence_key
    FROM (VALUES (app, target)) AS subject(application_id, run_id)
    LEFT JOIN run r ON (r.application_id, r.id) = (subject.application_id, subject.run_id)
    LEFT JOIN session s ON (s.application_id, s.id) = (r.application_id, r.session_id)
    LEFT JOIN credit_reservation c ON (c.application_id, c.run_id) = (subject.application_id, subject.run_id)
    LEFT JOIN LATERAL project_run_credit(c) p ON true
    LEFT JOIN credit_allocation a ON (a.application_id, a.tenant_id, a.revision)
      = (c.application_id, c.tenant_id, p.allocation_revision)
    WHERE (c.run_id IS NULL OR (c.actor_id IS NOT NULL AND COALESCE(c.visible_until > statement_timestamp(), true)))
      AND COALESCE(s.deletion_requested_at, s.route_deletion_requested_at) IS NULL
      AND (COALESCE(c.work_id, r.work_id) IS NULL OR work_payload_visible(app, COALESCE(c.work_id, r.work_id)))
  )
  INSERT INTO settlement_capture (application_id, kind, subject_id, tenant_id, actor_id,
    session_id, work_id, record, usage_key, seed)
  SELECT app, 'run_settlement', target, t.tenant_id, t.actor_id, t.session_id, t.work_id,
    jsonb_build_object('type', 'run_settlement', 'runId', target, 'workId', t.work_id,
      'tenantId', t.tenant_id, 'actorId', t.actor_id, 'terminalStatus', t.terminal,
      'usage', t.usage, 'accountedUsage', t.evidence,
      'accounting', CASE WHEN (t.c).run_id IS NOT NULL THEN jsonb_strip_nulls(jsonb_build_object(
        'runId', target, 'revision', (t.c).revision, 'status', t.accounting_status,
        'allocationRevision', t.allocation_revision, 'attemptId', (t.c).attempt_id,
        'held', t.held, 'committed', t.committed, 'reviewAt', settlement_json_date(t.review_at),
        'resetsAt', settlement_json_date((t.period_start + interval '1 month') AT TIME ZONE 'UTC'),
        'declaredProviderOvershoot', t.declared_provider_overshoot,
        'observedProviderOvershoot', t.observed_overshoot::text
      )) || jsonb_build_object('attemptId', (t.c).attempt_id) END),
    CASE WHEN t.usage IS NOT NULL OR t.evidence_key IS NOT NULL THEN jsonb_build_array(t.usage, t.evidence_key) END,
    backfill
  FROM tracked t
  WHERE t.actor_id IS NOT NULL AND ((t.c).run_id IS NOT NULL OR t.terminal IS NOT NULL)
  ON CONFLICT (application_id, kind, subject_id, transaction_id) DO UPDATE
    SET record = EXCLUDED.record, usage_key = EXCLUDED.usage_key
$$;
