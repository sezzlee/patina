LOCK TABLE run, session, workflow, workflow_invocation, workflow_event, run_event, gateway_operation,
    submission_receipt, runner_reservation, native_session_copy IN ACCESS EXCLUSIVE MODE;

CREATE TEMP TABLE retired_runs ON COMMIT DROP AS
SELECT r.application_id, r.id
FROM run r JOIN session s ON (s.application_id, s.id) = (r.application_id, r.session_id)
JOIN profile_revision p ON (p.profile_id, p.revision) = (s.profile_id, s.profile_revision)
WHERE r.status IN ('waiting_approval', 'recovering')
   OR (r.status IN ('queued', 'running', 'waiting_mcp_task')
       AND (r.retention = 'none' OR r.gateway_token IS NOT NULL OR r.work_id IS NOT NULL
            OR p.adapter <> 'patina' OR p.adapter_kind <> 'agent'));

DO $$
BEGIN
    IF EXISTS (SELECT FROM gateway_operation WHERE effect = 'legacy' AND state IN ('sent', 'task_pending')) THEN
        RAISE EXCEPTION 'Resolve uncertain legacy gateway operations before retiring their evidence';
    END IF;
    IF EXISTS (SELECT FROM runner_reservation WHERE released_at IS NULL AND revoked_at IS NULL)
       OR EXISTS (SELECT FROM native_session_copy WHERE volume_destroyed_at IS NULL) THEN
        RAISE EXCEPTION 'Drain runner reservations and remove native volumes before migration';
    END IF;
    IF EXISTS (SELECT FROM run WHERE retention_delivery_until > now()) THEN
        RAISE EXCEPTION 'Wait for non-retained delivery windows to expire';
    END IF;
    IF EXISTS (SELECT FROM run JOIN retired_runs USING (application_id, id)
        WHERE step_mutation_pending OR gateway_write_in_flight IS NOT NULL OR box_mutation_in_flight IS NOT NULL)
       OR EXISTS (SELECT FROM gateway_operation o JOIN retired_runs r
           ON (o.application_id, o.run_id) = (r.application_id, r.id)
           WHERE o.effect = 'write' AND o.state IN ('sent', 'task_pending')) THEN
        RAISE EXCEPTION 'Reconcile in-flight mutations before interrupting retired runs';
    END IF;
END;
$$;

UPDATE session SET execution_policy = execution_policy - 'identity' WHERE execution_policy ? 'identity';
UPDATE workflow SET request = request #- '{policy,identity}' WHERE request->'policy' ? 'identity';

CREATE FUNCTION pg_temp.retire_step_limits(node jsonb) RETURNS jsonb LANGUAGE plpgsql AS $$
DECLARE child text;
BEGIN
    IF node->>'kind' = 'agent' THEN RETURN node #- '{limits,maxSteps}'; END IF;
    FOREACH child IN ARRAY ARRAY['steps', 'branches'] LOOP
        IF node ? child THEN
            node := jsonb_set(node, ARRAY[child], (SELECT COALESCE(
                jsonb_agg(pg_temp.retire_step_limits(value) ORDER BY ordinality), '[]'::jsonb)
                FROM jsonb_array_elements(node->child) WITH ORDINALITY));
        END IF;
    END LOOP;
    FOREACH child IN ARRAY ARRAY['body', 'whenTrue', 'whenFalse'] LOOP
        IF node ? child THEN
            node := jsonb_set(node, ARRAY[child], pg_temp.retire_step_limits(node->child));
        END IF;
    END LOOP;
    RETURN node;
END;
$$;

UPDATE workflow SET request = jsonb_set(request, '{definition,root}',
    pg_temp.retire_step_limits(request #> '{definition,root}'))
WHERE rust_owned AND request #> '{definition,root}' @? '$.**.limits.maxSteps';
DROP FUNCTION pg_temp.retire_step_limits(jsonb);
UPDATE workflow_invocation SET request = request #- '{limits,maxSteps}' WHERE request->'limits' ? 'maxSteps';

ALTER TABLE workflow_invocation DROP CONSTRAINT workflow_invocation_target;
UPDATE workflow_invocation i
SET profile_id = s.profile_id, profile_revision = s.profile_revision
FROM run r JOIN session s ON (s.application_id, s.id) = (r.application_id, r.session_id)
WHERE (i.application_id, i.run_id) = (r.application_id, r.id) AND i.profile_id IS NULL;

UPDATE run SET request_digest = CASE WHEN octet_length(limit_aware_digest) = 32
                                     THEN limit_aware_digest ELSE ''::bytea END
WHERE request_digest IS DISTINCT FROM limit_aware_digest OR octet_length(request_digest) <> 32;

UPDATE submission_receipt receipt SET digest = r.request_digest, digest_version = 'limit-aware-v1'
FROM run r
WHERE (r.application_id, r.session_id, r.id) = (receipt.application_id, receipt.session_id, receipt.run_id)
  AND receipt.digest_version = 'legacy-v1' AND octet_length(r.limit_aware_digest) = 32;

UPDATE session s SET submission_receipt_coverage = false
WHERE EXISTS (SELECT FROM submission_receipt receipt
    WHERE (receipt.application_id, receipt.session_id) = (s.application_id, s.id)
      AND receipt.digest_version = 'legacy-v1' AND receipt.accepted_at > now() - submission_receipt_retention());

DELETE FROM submission_receipt WHERE digest_version = 'legacy-v1';

DO $$
BEGIN
    IF EXISTS (SELECT FROM workflow_invocation WHERE profile_id IS NULL) THEN
        RAISE EXCEPTION 'Reconcile route-only workflow invocations without a recorded profile';
    END IF;
END;
$$;

WITH codes(previous, current_code) AS (VALUES
    ('output_schema_mismatch', 'provider_error'),
    ('sandbox_start_failed', 'internal'),
    ('adapter_crashed', 'interrupted')
), runs AS (
    UPDATE run SET failure_code = current_code FROM codes WHERE failure_code = previous
), events AS (
    UPDATE run_event SET payload = jsonb_set(payload, '{failure,code}', to_jsonb(current_code))
    FROM codes WHERE type IN ('run.failed', 'status.changed') AND payload #>> '{failure,code}' = previous
), invocations AS (
    UPDATE workflow_invocation SET failure_code = current_code FROM codes WHERE failure_code = previous
)
UPDATE workflow_event SET payload = jsonb_set(payload, '{code}', to_jsonb(current_code))
FROM codes WHERE type IN ('invocation.failed', 'invocation.retrying') AND payload->>'code' = previous;

UPDATE run SET attention = 'recovery_unsupported' WHERE attention = 'tool_outcome_uncertain';
UPDATE run_event SET payload = jsonb_set(payload, '{status}', '"running"')
WHERE type = 'status.changed' AND payload->>'status' IN ('waiting_approval', 'recovering');

WITH stopped AS (
    UPDATE run SET status = 'failed', failure_code = 'interrupted',
        failure_message = 'Run interrupted by retirement of its execution mode.',
        finished_at = now(), updated_at = now(), lease_owner = NULL, lease_expires_at = NULL,
        gateway_token = NULL, gateway_fenced_token = NULL, gateway_claim_binding = NULL,
        durable_fence = CASE WHEN durable_fence IS NOT NULL THEN fence + 1 END,
        fence = fence + 1, last_event_seq = last_event_seq + 1
    WHERE (application_id, id) IN (SELECT application_id, id FROM retired_runs)
    RETURNING application_id, id, last_event_seq, failure_code, failure_message
), ended AS (
    UPDATE attempt SET ended_at = now() FROM stopped WHERE run_id = stopped.id AND ended_at IS NULL
), released AS (
    DELETE FROM provider_run_permit p USING stopped s WHERE (p.application_id, p.run_id) = (s.application_id, s.id)
), dequeued AS (
    DELETE FROM outbox USING stopped WHERE run_id = stopped.id
)
INSERT INTO run_event (application_id, run_id, seq, type, payload)
SELECT application_id, id, last_event_seq, 'run.failed',
    jsonb_build_object('failure', jsonb_build_object('code', failure_code, 'message', failure_message))
FROM stopped;

INSERT INTO work_credit_entry (application_id, work_id, closes_parent)
SELECT application_id, work_id, true FROM work_credit_reservation WHERE NOT closed;

SET CONSTRAINTS ALL IMMEDIATE;

DELETE FROM gateway_operation WHERE effect = 'legacy';
UPDATE run_event SET type = 'status.changed', payload = '{"status":"running"}'
WHERE type = 'approval.requested' AND payload->>'kind' IN ('command', 'file_change');
DELETE FROM run_approval WHERE kind IN ('command', 'file_change');
DELETE FROM settlement_backfill WHERE kind = 'work';
DELETE FROM settlement_capture WHERE kind = 'work_accounting';
DELETE FROM settlement_record WHERE kind = 'work_accounting';
DELETE FROM maintenance_receipt WHERE kind = 'work';
UPDATE settlement_capture SET record = record - 'workId' WHERE record ? 'workId';
UPDATE settlement_record SET record = record - 'workId' WHERE record ? 'workId';

CREATE OR REPLACE FUNCTION stamp_run_gateway_registration()
RETURNS trigger
LANGUAGE plpgsql AS $$
DECLARE current_generation bigint;
BEGIN
  IF NEW.gateway_version IS NULL THEN
    NEW.gateway_registration_generation := NULL;
    RETURN NEW;
  END IF;
  SELECT a.gateway_registration_generation INTO current_generation
  FROM application a WHERE a.id = NEW.application_id AND a.tool_gateway_url IS NOT NULL
  FOR SHARE;
  IF current_generation IS NULL OR (NEW.gateway_registration_generation IS NOT NULL
      AND NEW.gateway_registration_generation <> current_generation) THEN
    RAISE EXCEPTION 'The gateway registration is unavailable' USING ERRCODE = 'check_violation';
  END IF;
  NEW.gateway_registration_generation := current_generation;
  RETURN NEW;
END;
$$;

CREATE OR REPLACE FUNCTION assert_run_gateway_registration()
RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
  IF NEW.gateway_registration_generation IS DISTINCT FROM OLD.gateway_registration_generation THEN
    RAISE EXCEPTION 'The admitted gateway generation is immutable' USING ERRCODE = 'check_violation';
  END IF;
  IF OLD.status = 'queued' AND NEW.status = 'running'
    AND OLD.gateway_registration_generation IS NOT NULL
    AND OLD.gateway_fenced_token IS NULL
  THEN RETURN NULL; END IF;
  IF (
    (OLD.status = 'queued' AND NEW.status = 'running'
      AND (OLD.gateway_registration_generation IS NOT NULL
        OR OLD.gateway_version IS NOT NULL))
    OR (NEW.status IN ('queued', 'running') AND (
      (NEW.gateway_fenced_token IS NOT NULL AND NEW.gateway_fenced_token IS DISTINCT FROM OLD.gateway_fenced_token)
    ))
  ) AND NOT EXISTS (
    SELECT 1 FROM application a WHERE a.id = OLD.application_id AND a.tool_gateway_url IS NOT NULL
      AND a.gateway_registration_generation = OLD.gateway_registration_generation
  ) THEN RETURN NULL; END IF;
  RETURN NEW;
END;
$$;

CREATE OR REPLACE FUNCTION invalidate_gateway_grants(app_id uuid, current_generation bigint)
RETURNS void
LANGUAGE plpgsql AS $$
BEGIN
  WITH due AS (
    SELECT r.application_id, r.id, t.tool_call_id,
      EXISTS (SELECT FROM gateway_operation o
              WHERE (o.application_id, o.run_id) = (r.application_id, r.id)
                AND o.state = 'task_pending') AS unresolved
    FROM run r
    LEFT JOIN run_mcp_task t ON (t.application_id, t.run_id) = (r.application_id, r.id)
      AND t.phase IN ('working', 'ready')
    WHERE r.application_id = app_id AND r.status IN ('queued', 'waiting_mcp_task')
      AND r.gateway_registration_generation IS DISTINCT FROM current_generation
      AND r.gateway_fenced_token IS NOT NULL
    ORDER BY r.id
    FOR NO KEY UPDATE OF r
  ), stopped AS (
    UPDATE run r SET
      status = CASE WHEN due.unresolved THEN 'needs_attention'::run_status
                    ELSE 'failed'::run_status END,
      gateway_fenced_token = NULL,
      failure_code = CASE WHEN NOT due.unresolved THEN 'tool_gateway_unavailable' END,
      failure_message = CASE WHEN NOT due.unresolved THEN 'The gateway registration changed.' END,
      attention = CASE WHEN due.unresolved THEN 'recovery_unsupported' END,
      attention_at = CASE WHEN due.unresolved THEN now() END,
      finished_at = CASE WHEN NOT due.unresolved THEN now() END,
      fence = CASE WHEN due.tool_call_id IS NOT NULL THEN r.fence + 1 ELSE r.fence END,
      last_event_seq = r.last_event_seq + 1 + (due.tool_call_id IS NOT NULL)::int,
      updated_at = now()
    FROM due WHERE (r.application_id, r.id) = (due.application_id, due.id)
    RETURNING r.id, r.last_event_seq, r.status, due.tool_call_id, due.unresolved
  ), undispatched AS (
    DELETE FROM outbox o USING stopped s WHERE o.run_id = s.id AND o.topic = 'run.dispatch'
  ), closed AS (
    INSERT INTO run_event (application_id, run_id, seq, type, payload)
    SELECT app_id, s.id, s.last_event_seq - 1, 'tool.completed',
      jsonb_build_object('toolCallId', s.tool_call_id,
        'outcome', CASE WHEN s.unresolved THEN 'uncertain' ELSE 'failed' END)
    FROM stopped s WHERE s.tool_call_id IS NOT NULL
  )
  INSERT INTO run_event (application_id, run_id, seq, type, payload)
  SELECT app_id, s.id, s.last_event_seq,
    CASE WHEN s.status = 'failed' THEN 'run.failed' ELSE 'status.changed' END,
    CASE WHEN s.status = 'failed'
      THEN '{"failure":{"code":"tool_gateway_unavailable","message":"The gateway registration changed."}}'::jsonb
      ELSE '{"status":"needs_attention"}'::jsonb END
  FROM stopped s;

  UPDATE run r SET gateway_fenced_token = NULL,
    cancel_requested_at = CASE
      WHEN r.gateway_registration_generation IS NULL
      THEN COALESCE(r.cancel_requested_at, now()) ELSE r.cancel_requested_at END
  WHERE r.application_id = app_id AND r.gateway_registration_generation IS DISTINCT FROM current_generation
    AND r.gateway_fenced_token IS NOT NULL;

  UPDATE workflow w SET gateway_fenced_token = NULL, gateway_token_digest = NULL,
    pending_failure = '{"code":"tool_gateway_unavailable","message":"The gateway registration changed."}'::jsonb,
    cancel_requested_at = coalesce(w.cancel_requested_at, now()), due_at = now(),
    updated_at = greatest(w.updated_at, now())
  WHERE w.application_id = app_id AND w.rust_owned AND w.status = 'running'
    AND w.gateway_fenced_token IS NOT NULL
    AND w.gateway_registration_generation IS DISTINCT FROM current_generation;
END;
$$;

CREATE OR REPLACE FUNCTION reject_run_for_deleting_session()
RETURNS trigger
LANGUAGE plpgsql AS $$
DECLARE
  bound session;
BEGIN
  SELECT s.* INTO bound FROM session s
  WHERE (s.application_id, s.id) = (NEW.application_id, NEW.session_id) FOR SHARE;

  IF NOT FOUND THEN RETURN NEW; END IF;
  IF bound.deletion_requested_at IS NOT NULL THEN
    RAISE EXCEPTION 'The session is pending deletion.'
      USING ERRCODE = 'check_violation', CONSTRAINT = 'run_session_pending_deletion';
  END IF;
  RETURN NEW;
END;
$$;

CREATE OR REPLACE FUNCTION record_removed_resource() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF OLD.deletion_requested_at IS NULL THEN RETURN NULL; END IF;
  DELETE FROM settlement_capture c WHERE (c.application_id, c.session_id) = (OLD.application_id, OLD.id);
  DELETE FROM settlement_record r WHERE (r.application_id, r.session_id) = (OLD.application_id, OLD.id);
  INSERT INTO maintenance_receipt (application_id, tenant_id, actor_id, kind, subject_id)
  VALUES (OLD.application_id, OLD.tenant_id, OLD.actor_id, 'session', OLD.id)
  ON CONFLICT DO NOTHING;
  RETURN NULL;
END;
$$;

CREATE OR REPLACE FUNCTION capture_run_settlement(app uuid, target uuid, backfill boolean DEFAULT false)
RETURNS void
LANGUAGE sql AS $$
  WITH tracked AS (
    SELECT c, p.status AS accounting_status, p.held, p.committed, p.review_at,
      p.period_start, p.allocation_revision, p.observed_overshoot, COALESCE(c.tenant_id, s.tenant_id) AS tenant_id,
      COALESCE(c.actor_id, s.actor_id) AS actor_id,
      COALESCE(c.session_id, s.id) AS session_id,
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
      AND s.deletion_requested_at IS NULL
  )
  INSERT INTO settlement_capture (application_id, kind, subject_id, tenant_id, actor_id,
    session_id, record, usage_key, seed)
  SELECT app, 'run_settlement', target, t.tenant_id, t.actor_id, t.session_id,
    jsonb_build_object('type', 'run_settlement', 'runId', target,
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

CREATE OR REPLACE FUNCTION capture_settlement_transition()
RETURNS trigger
LANGUAGE plpgsql AS $$
DECLARE
  app uuid := CASE WHEN TG_OP = 'DELETE' THEN OLD.application_id ELSE NEW.application_id END;
  target_run uuid;
BEGIN
  CASE TG_TABLE_NAME
    WHEN 'run' THEN target_run := NEW.id;
    WHEN 'credit_reservation' THEN target_run := NEW.run_id;
    WHEN 'credit_observation' THEN
      target_run := CASE WHEN TG_OP = 'DELETE' THEN OLD.run_id ELSE NEW.run_id END;
      PERFORM 1 FROM credit_reservation c
      WHERE (c.application_id, c.run_id) = (app, target_run)
        AND c.status IN ('pending', 'settled', 'unresolved');
      IF NOT FOUND THEN RETURN NULL; END IF;
  END CASE;
  IF target_run IS NOT NULL THEN
    PERFORM capture_run_settlement(app, target_run);
  END IF;
  RETURN NULL;
END;
$$;

CREATE OR REPLACE FUNCTION publish_settlement_batch(app uuid, batch_size integer)
RETURNS integer
LANGUAGE plpgsql AS $$
DECLARE
  staged settlement_capture;
  prior settlement_record;
  watermark bigint;
  start_position bigint;
BEGIN
  INSERT INTO settlement_watermark (application_id) VALUES (app) ON CONFLICT DO NOTHING;
  SELECT w.position INTO watermark FROM settlement_watermark w WHERE w.application_id = app
  FOR NO KEY UPDATE OF w SKIP LOCKED;
  IF NOT FOUND THEN RETURN 0; END IF;
  start_position := watermark;
  FOR staged IN SELECT c.* FROM settlement_capture c WHERE c.application_id = app ORDER BY c.id LIMIT batch_size
  LOOP
    DELETE FROM settlement_capture c WHERE c.id = staged.id;

    IF NOT FOUND THEN CONTINUE; END IF;
    SELECT r.* INTO prior FROM settlement_record r
    WHERE (r.application_id, r.kind, r.subject_id) = (app, staged.kind, staged.subject_id)
    ORDER BY r.position DESC LIMIT 1;
    IF FOUND AND staged.record->>'terminalStatus' IS NULL
      AND prior.record->>'terminalStatus' IS NOT NULL
    THEN

      staged.record := staged.record || jsonb_build_object(
        'terminalStatus', prior.record->'terminalStatus', 'usage', prior.record->'usage');
      IF prior.record->>'usage' IS NOT NULL THEN
        staged.usage_key := jsonb_build_array(prior.record->'usage', staged.usage_key->1);
      END IF;
    END IF;
    IF FOUND AND (staged.seed OR (prior.record = staged.record AND prior.usage_key IS NOT DISTINCT FROM staged.usage_key))
    THEN CONTINUE; END IF;
    watermark := watermark + 1;
    INSERT INTO settlement_record (application_id, position, kind, subject_id, tenant_id, actor_id,
      session_id, record, usage_key, usage_sequence, accounting_revision)
    VALUES (app, watermark, staged.kind, staged.subject_id, staged.tenant_id, staged.actor_id,
      staged.session_id, staged.record, staged.usage_key,
      COALESCE(prior.usage_sequence, 0) + (prior.usage_key IS DISTINCT FROM staged.usage_key)::int,
      (staged.record #>> '{accounting,revision}')::bigint);
  END LOOP;
  IF watermark > start_position THEN
    UPDATE settlement_watermark w SET position = watermark WHERE w.application_id = app;
  END IF;
  RETURN (watermark - start_position)::int;
END;
$$;

CREATE OR REPLACE FUNCTION seed_run_settlement(app uuid, target uuid)
RETURNS void
LANGUAGE plpgsql AS $$
DECLARE
  owner_session uuid;
BEGIN
  SELECT COALESCE(c.session_id, r.session_id)
  INTO owner_session
  FROM (VALUES (app, target)) AS subject(application_id, run_id)
  LEFT JOIN run r ON (r.application_id, r.id) = (subject.application_id, subject.run_id)
  LEFT JOIN credit_reservation c ON (c.application_id, c.run_id) = (subject.application_id, subject.run_id);
  IF owner_session IS NULL THEN RETURN; END IF;

  PERFORM 1 FROM session s WHERE (s.application_id, s.id) = (app, owner_session) FOR SHARE OF s;
  IF NOT FOUND THEN RETURN; END IF;
  PERFORM capture_run_settlement(app, target, true);
END;
$$;

CREATE OR REPLACE FUNCTION apply_credit_entry() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  UPDATE credit_budget b
  SET held = b.held + NEW.held_delta, committed = b.committed + NEW.committed_delta
  FROM credit_reservation r
  WHERE (r.application_id, r.tenant_id, r.run_id) = (NEW.application_id, NEW.tenant_id, NEW.run_id)
    AND (b.application_id, b.tenant_id, b.period_start) = (r.application_id, r.tenant_id, r.period_start);
  RETURN NEW;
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

CREATE OR REPLACE FUNCTION record_credit_usage(app uuid, tenant text, target_run uuid, target_attempt uuid, expected_revision bigint, report_basis text, report_epoch bigint, source_seq bigint, has_source_seq boolean, input_tokens bigint, output_tokens bigint, report_complete boolean, reconcile boolean)
RETURNS text
LANGUAGE plpgsql AS $$
DECLARE
    reservation credit_reservation;
    budget credit_budget;
    policy credit_allocation;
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
           OR reservation.visible_until <= clock_timestamp() THEN
            RETURN 'not_found';
        END IF;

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

    IF total.credits < 0 OR (total.complete AND reservation.status IN ('settled', 'unresolved')
       AND budget.committed + budget.held + correction > budget.ceiling) THEN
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

CREATE OR REPLACE FUNCTION settle_credit_reservation(reservation credit_reservation, next_status text, charge bigint, overshoot numeric)
RETURNS void
LANGUAGE plpgsql AS $$
DECLARE
    next_revision bigint := reservation.revision + 1;
    hold_change bigint := 0;
    entry_kind text := next_status;
BEGIN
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

CREATE FUNCTION mirror_run_request_digest() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    NEW.limit_aware_digest := NEW.request_digest;
    RETURN NEW;
END;
$$;

CREATE TRIGGER run_mirror_request_digest BEFORE INSERT ON run
FOR EACH ROW EXECUTE FUNCTION mirror_run_request_digest();

CREATE OR REPLACE FUNCTION record_submission_receipt()
RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    DELETE FROM submission_receipt
    WHERE application_id = NEW.application_id AND session_id = NEW.session_id
      AND idempotency_key = NEW.idempotency_key
      AND accepted_at <= statement_timestamp() - submission_receipt_retention();

    INSERT INTO submission_receipt (
        application_id, session_id, idempotency_key, run_id, digest_version, digest,
        profile_id, profile_revision, accepted_at
    )
    SELECT NEW.application_id, NEW.session_id, NEW.idempotency_key, NEW.id,
           'limit-aware-v1', NEW.request_digest,
           s.profile_id, s.profile_revision, NEW.created_at
    FROM session s
    WHERE s.application_id = NEW.application_id AND s.id = NEW.session_id
      AND s.deletion_requested_at IS NULL
    ON CONFLICT (session_id, idempotency_key) DO UPDATE SET
        run_id = EXCLUDED.run_id,
        digest_version = EXCLUDED.digest_version,
        digest = EXCLUDED.digest,
        profile_id = EXCLUDED.profile_id,
        profile_revision = EXCLUDED.profile_revision,
        accepted_at = EXCLUDED.accepted_at,
        key_reused = true;
    RETURN NEW;
END;
$$;

CREATE OR REPLACE FUNCTION seed_submission_receipt(source run)
RETURNS void
LANGUAGE plpgsql AS $$
BEGIN
    IF octet_length(source.request_digest) <> 32 OR
       source.created_at <= statement_timestamp() - submission_receipt_retention() THEN RETURN; END IF;

    INSERT INTO submission_receipt AS receipt (
        application_id, session_id, idempotency_key, run_id, digest_version, digest,
        profile_id, profile_revision, accepted_at
    )
    SELECT source.application_id, source.session_id, source.idempotency_key, source.id,
           'limit-aware-v1', source.request_digest,
           s.profile_id, s.profile_revision, source.created_at
    FROM session s
    WHERE (s.application_id, s.id) = (source.application_id, source.session_id)
      AND NOT s.submission_receipt_coverage AND s.deletion_requested_at IS NULL
    FOR SHARE OF s
    ON CONFLICT (session_id, idempotency_key) DO UPDATE SET key_reused = true
    WHERE receipt.run_id <> EXCLUDED.run_id AND NOT receipt.key_reused;
END;
$$;

CREATE OR REPLACE FUNCTION guard_durable_run_transition()
RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF OLD.durable_fence IS NOT NULL THEN
        IF OLD.status = 'queued' AND NEW.status = 'running'
           AND NEW.durable_fence IS DISTINCT FROM NEW.fence THEN
            RETURN NULL;
        END IF;
        IF OLD.status = 'running'
           AND NEW.fence > OLD.fence
           AND NEW.durable_fence IS DISTINCT FROM NEW.fence
           AND NEW.failure_code IS DISTINCT FROM 'tool_gateway_unavailable' THEN
            RETURN NULL;
        END IF;
    END IF;
    RETURN NEW;
END;
$$;

CREATE OR REPLACE FUNCTION enforce_run_fenced_gateway_execution()
RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
  IF NEW.status = 'running' AND NEW.gateway_claim_binding IS NULL THEN
    RAISE EXCEPTION 'A fenced gateway run requires a compatible worker claim'
      USING ERRCODE = 'check_violation';
  END IF;
  IF NEW.status NOT IN ('queued', 'running', 'waiting_mcp_task') THEN
    NEW.gateway_fenced_token := NULL;
  END IF;
  RETURN NEW;
END;
$$;

DROP TRIGGER run_assert_gateway_registration ON run;
DROP TRIGGER run_enforce_fenced_gateway_execution ON run;

DROP TRIGGER dispatch_credential_auth_rejection ON dispatch_credential;
DROP TRIGGER dispatch_credential_preserve_fingerprint ON dispatch_credential;
DROP TRIGGER run_enforce_dispatch_revision ON run;
DROP TRIGGER run_enforce_dispatch_capacity ON run;
DROP TRIGGER run_enforce_qualified_reservation ON run;
DROP TRIGGER runner_bind_credential_fingerprint ON runner_reservation;
DROP TRIGGER native_checkpoint_bundle_immutable ON native_checkpoint_bundle;
DROP TRIGGER session_schedule_native_copy_deletion ON session;
DROP TRIGGER run_clear_native_placement_candidate ON run;
DROP TRIGGER route_policy_immutable ON route_policy;
DROP TRIGGER route_policy_member_immutable ON route_policy_member;
DROP TRIGGER session_enforce_bound_source ON session;
DROP TRIGGER run_enforce_route_binding ON run;
DROP TRIGGER session_mark_bound_deletion ON session;
DROP TRIGGER session_require_bound_cleanup_worker ON session;
DROP TRIGGER session_hide_bound_accounting ON session;
DROP TRIGGER session_remove_bound_receipts ON session;
DROP TRIGGER run_enforce_work_claim ON run;
DROP TRIGGER run_preserve_parked_work ON run;
DROP TRIGGER run_requires_work_child_evidence ON run;
DROP TRIGGER session_protect_work_deletion ON session;
DROP TRIGGER protect_work_event_pins ON run_event;
DROP TRIGGER work_checkpoint_immutable ON work_checkpoint;
DROP TRIGGER work_credit_entry_balance ON work_credit_entry;
DROP TRIGGER work_record_removal ON work;
DROP TRIGGER settlement_work_credit ON work_credit_reservation;
DROP TRIGGER run_guard_unretained_result ON run;
DROP TRIGGER run_event_guard_unretained ON run_event;
DROP TRIGGER run_scrub_unretained_input ON run;

UPDATE session SET deletion_requested_at = COALESCE(route_deletion_requested_at, now())
WHERE deletion_requested_at IS NULL AND (route_deletion_requested_at IS NOT NULL
    OR (work_id IS NOT NULL AND NOT work_payload_visible(application_id, work_id)));

DROP FUNCTION reject_route_policy_mutation();
DROP FUNCTION enforce_bound_session_source();
DROP FUNCTION enforce_route_binding_on_claim();
DROP FUNCTION mark_bound_session_deletion();
DROP FUNCTION require_bound_cleanup_worker();
DROP FUNCTION may_clean_bound_session(session, uuid);
DROP FUNCTION eligible_route_deployments(uuid, text, text, text, uuid, uuid);
DROP FUNCTION clear_native_placement_candidate();
DROP FUNCTION reject_native_bundle_update();
DROP FUNCTION schedule_native_copy_deletion();
DROP FUNCTION native_runner_owns_copy(session, runner_reservation);
DROP FUNCTION native_placement_worker(uuid, text, text);
DROP FUNCTION native_session_open(session);
DROP FUNCTION bind_runner_credential_fingerprint();
DROP FUNCTION enforce_dispatch_revision();
DROP FUNCTION enforce_run_dispatch_capacity();
DROP FUNCTION enforce_qualified_reservation();
DROP FUNCTION audit_dispatch_auth_rejection();
DROP FUNCTION preserve_dispatch_credential_fingerprint();
DROP FUNCTION verify_dispatch_credential(text, text, bytea, timestamp with time zone);
DROP FUNCTION operate_dispatch_credential(text, text, text, text);
DROP FUNCTION scheduler_class_available(text, text);
DROP FUNCTION scheduler_host_available(text, integer, text);
DROP FUNCTION scheduler_pool_capacity(text);
DROP FUNCTION dispatch_window_available(dispatch_quota, integer);
DROP FUNCTION qualified_dispatch_credential(dispatch_profile, profile_revision, dispatch_credential, worker_registration);
DROP FUNCTION qualified_openai_responses_credential(dispatch_profile, profile_revision, dispatch_credential, worker_registration);
DROP FUNCTION qualified_codex_dispatch_credential(dispatch_profile, profile_revision, dispatch_credential, worker_registration);
DROP FUNCTION valid_codex_profile_settings(jsonb);
DROP FUNCTION enforce_work_claim();
DROP FUNCTION preserve_parked_work_run();
DROP FUNCTION require_work_child_evidence();
DROP FUNCTION enforce_work_session_deletion();
DROP FUNCTION protect_work_event_pins();
DROP FUNCTION immutable_work_checkpoint();
DROP FUNCTION apply_work_credit_entry();
DROP FUNCTION seed_work_accounting(uuid, uuid);
DROP FUNCTION capture_work_accounting(uuid, uuid, boolean);
DROP FUNCTION work_dispatch_allowed(uuid, uuid);
DROP FUNCTION work_pin_valid(uuid, uuid, text, integer, text);
DROP FUNCTION work_payload_visible(uuid, uuid);
DROP FUNCTION guard_unretained_run_result();
DROP FUNCTION guard_unretained_event();
DROP FUNCTION scrub_unretained_run_input();
DROP FUNCTION redact_unretained_event(text, jsonb);
DROP FUNCTION redact_unretained_result(jsonb);

ALTER TABLE run
    DROP CONSTRAINT run_dispatch_expirations_valid,
    DROP CONSTRAINT run_work_attachment_valid,
    DROP CONSTRAINT run_gateway_token_only_while_executing,
    DROP CONSTRAINT run_capacity_wait_valid,
    DROP CONSTRAINT run_retention_check;

ALTER TABLE session
    DROP CONSTRAINT session_native_placement_valid,
    DROP CONSTRAINT session_route_binding_valid,
    DROP CONSTRAINT session_route_credential_fkey,
    DROP CONSTRAINT session_route_member_fkey;

ALTER TABLE workflow
    DROP CONSTRAINT workflow_gateway_grant_versions,
    DROP CONSTRAINT workflow_gateway_token_only_while_running;

DROP INDEX session_route_pending_deletion;
DROP INDEX credit_reservation_work;
DROP INDEX scheduler_work_credit;
DROP INDEX session_work_cleanup;
DROP INDEX settlement_capture_work;
DROP INDEX settlement_record_work;
DROP INDEX gateway_operation_legacy_sent_idx;
DROP INDEX run_unretained_scrub_idx;

ALTER TABLE workflow DROP CONSTRAINT workflow_sealed_grant;
ALTER TABLE run DROP CONSTRAINT run_gateway_descriptor_valid;
DROP INDEX run_active_gateway_grants;

ALTER TABLE submission_receipt DROP CONSTRAINT submission_receipt_digest_version,
    ADD CONSTRAINT submission_receipt_digest_version CHECK (digest_version = 'limit-aware-v1') NOT VALID;
ALTER TABLE maintenance_receipt DROP CONSTRAINT maintenance_receipt_kind_check,
    ADD CONSTRAINT maintenance_receipt_kind_check CHECK (kind = 'session') NOT VALID;
ALTER TABLE settlement_backfill DROP CONSTRAINT settlement_backfill_kind_check,
    ADD CONSTRAINT settlement_backfill_kind_check CHECK (kind IN ('run', 'credit')) NOT VALID;
ALTER TABLE settlement_capture DROP CONSTRAINT settlement_capture_kind_check,
    ADD CONSTRAINT settlement_capture_kind_check CHECK (kind = 'run_settlement') NOT VALID;
ALTER TABLE settlement_record DROP CONSTRAINT settlement_record_kind_check,
    ADD CONSTRAINT settlement_record_kind_check CHECK (kind = 'run_settlement') NOT VALID;
ALTER TABLE run_approval DROP CONSTRAINT run_approval_kind_known,
    ADD CONSTRAINT run_approval_kind_known CHECK (kind IN ('gateway_tool', 'external_tool')) NOT VALID;
ALTER TABLE gateway_operation ALTER COLUMN effect DROP DEFAULT,
    DROP CONSTRAINT gateway_operation_effect_known,
    ADD CONSTRAINT gateway_operation_effect_known CHECK (effect IN ('read', 'write')) NOT VALID;
ALTER TABLE workflow_invocation ADD CONSTRAINT workflow_invocation_target
    CHECK (profile_id IS NOT NULL AND (profile_revision IS NULL OR profile_revision > 0)) NOT VALID;
ALTER TABLE workflow ADD CONSTRAINT workflow_sealed_grant CHECK (NOT rust_owned OR
    (gateway_fenced_token IS NULL AND gateway_token_digest IS NULL) OR
    (status = 'running' AND gateway_fenced_token IS NOT NULL AND gateway_token_digest IS NOT NULL
        AND octet_length(gateway_token_digest) = 32 AND gateway_registration_generation IS NOT NULL
        AND gateway_product_fence IS NOT NULL AND gateway_product_fence > 0
        AND gateway_grant_generation IS NOT NULL AND gateway_grant_generation > 0)) NOT VALID;
ALTER TABLE run ADD CONSTRAINT run_gateway_descriptor_valid CHECK (
    (gateway_version IS NULL AND gateway_product_fence IS NULL AND gateway_grant_generation IS NULL
        AND gateway_fenced_token IS NULL AND gateway_claim_binding IS NULL) OR
    (gateway_version IS NOT NULL AND gateway_version = 1
        AND gateway_product_fence IS NOT NULL AND gateway_product_fence > 0
        AND gateway_grant_generation IS NOT NULL AND gateway_grant_generation > 0)) NOT VALID;

ALTER TABLE submission_receipt VALIDATE CONSTRAINT submission_receipt_digest_version;
ALTER TABLE maintenance_receipt VALIDATE CONSTRAINT maintenance_receipt_kind_check;
ALTER TABLE settlement_backfill VALIDATE CONSTRAINT settlement_backfill_kind_check;
ALTER TABLE settlement_capture VALIDATE CONSTRAINT settlement_capture_kind_check;
ALTER TABLE settlement_record VALIDATE CONSTRAINT settlement_record_kind_check;
ALTER TABLE run_approval VALIDATE CONSTRAINT run_approval_kind_known;
ALTER TABLE gateway_operation VALIDATE CONSTRAINT gateway_operation_effect_known;
ALTER TABLE workflow_invocation VALIDATE CONSTRAINT workflow_invocation_target;
ALTER TABLE workflow VALIDATE CONSTRAINT workflow_sealed_grant;
ALTER TABLE run VALIDATE CONSTRAINT run_gateway_descriptor_valid;

ALTER TABLE run
    DROP COLUMN dispatch_revision,
    DROP COLUMN dispatch_expirations,
    DROP COLUMN work_id,
    DROP COLUMN work_attachment_expires_at,
    DROP COLUMN work_dispatch_pending,
    DROP COLUMN gateway_token,
    DROP COLUMN capacity_reason,
    DROP COLUMN capacity_retry_at,
    DROP COLUMN capacity_deferrals,
    DROP COLUMN retention,
    DROP COLUMN retention_delivery_until,
    DROP COLUMN delivery_result,
    DROP COLUMN delivery_failure_message;

ALTER TABLE worker_registration
    DROP COLUMN capacity_host;

ALTER TABLE session
    DROP COLUMN native_state,
    DROP COLUMN native_turn_evidence,
    DROP COLUMN native_placement_generation,
    DROP COLUMN native_placement_candidate,
    DROP COLUMN native_copy_id,
    DROP COLUMN native_bundle_id,
    DROP COLUMN route_id,
    DROP COLUMN route_policy_revision,
    DROP COLUMN route_credential_generation,
    DROP COLUMN route_host,
    DROP COLUMN route_compatibility,
    DROP COLUMN reconstructed_from,
    DROP COLUMN route_deletion_requested_at,
    DROP COLUMN work_id;

ALTER TABLE workflow_invocation
    DROP COLUMN route_id;

ALTER TABLE credit_reservation
    DROP COLUMN work_id;

ALTER TABLE settlement_capture
    DROP COLUMN work_id;

ALTER TABLE settlement_record
    DROP COLUMN work_id;

ALTER TABLE workflow
    DROP COLUMN gateway_token;

DROP TABLE work_checkpoint;
DROP TABLE work_command;
DROP TABLE work_credit_entry;
DROP TABLE work_credit_reservation;
DROP TABLE work_segment;
DROP TABLE work_tenant_deletion;
DROP TABLE work;
DROP TABLE native_checkpoint_bundle;
DROP TABLE native_session_copy;
DROP TABLE route_policy_member;
DROP TABLE route_policy;
DROP TABLE dispatch_quota_attempt;
DROP TABLE runner_reservation;
DROP TABLE runner_host;
DROP TABLE dispatch_profile;
DROP TABLE dispatch_credential_audit;
DROP TABLE dispatch_credential;
DROP TABLE dispatch_scheduler_pool;
DROP TABLE dispatch_quota;
DROP TABLE IF EXISTS _prisma_migrations;

DROP TRIGGER settlement_run_terminal ON run;
DROP TRIGGER run_clear_mcp_bearers ON run;
DROP TRIGGER run_clear_mcp_inputs ON run;
DROP TRIGGER run_clear_parked_turn ON run;
DROP TRIGGER patina_run_capacity_release ON run;
DROP TRIGGER patina_run_cancel_request ON run;
DROP TRIGGER run_clear_terminal_steps ON run;
DROP TRIGGER run_guard_long_run_claim ON run;
DROP TRIGGER run_clear_terminal_control ON run;
DROP TRIGGER settle_terminal_model_call_credit ON run;
DROP TRIGGER release_abandoned_delegation ON run;
DROP TRIGGER settle_unstarted_workflow_attempt ON run;

DROP INDEX run_lease_expiry;
DROP INDEX run_workflow_active;
DROP INDEX run_holds_capacity;
DROP INDEX run_one_active_per_session;
DROP INDEX run_parked;

ALTER TABLE run
    DROP CONSTRAINT run_lease_matches_status,
    DROP CONSTRAINT run_fenced_gateway_token_only_while_executing,
    DROP CONSTRAINT run_attention_matches_status,
    DROP CONSTRAINT run_failure_matches_status,
    DROP CONSTRAINT run_fenced_gateway_claim_binding_required,
    DROP CONSTRAINT run_finished_matches_status,
    DROP CONSTRAINT run_result_matches_status,
    ALTER COLUMN status DROP DEFAULT;

ALTER TYPE run_status RENAME TO old_run_status;
CREATE TYPE run_status AS ENUM ('queued', 'running', 'waiting_mcp_task', 'needs_attention', 'succeeded', 'failed', 'cancelled');
ALTER TABLE run ALTER COLUMN status TYPE run_status USING status::text::run_status;
ALTER TABLE run ALTER COLUMN status SET DEFAULT 'queued';
DROP TYPE old_run_status;

ALTER TABLE run
    ADD CONSTRAINT run_lease_matches_status CHECK ((status = 'running') = (lease_owner IS NOT NULL)) NOT VALID,
    ADD CONSTRAINT run_fenced_gateway_token_only_while_executing CHECK (
        gateway_fenced_token IS NULL OR status IN ('queued', 'running', 'waiting_mcp_task')) NOT VALID,
    ADD CONSTRAINT run_attention_matches_status CHECK ((status = 'needs_attention') = (attention IS NOT NULL)) NOT VALID,
    ADD CONSTRAINT run_failure_matches_status CHECK ((status = 'failed') = (failure_code IS NOT NULL)
        AND (failure_code IS NULL) = (failure_message IS NULL)) NOT VALID,
    ADD CONSTRAINT run_fenced_gateway_claim_binding_required CHECK (
        gateway_version IS NULL OR status <> 'running' OR gateway_claim_binding IS NOT NULL) NOT VALID,
    ADD CONSTRAINT run_finished_matches_status CHECK (
        (status IN ('succeeded', 'failed', 'cancelled')) = (finished_at IS NOT NULL)) NOT VALID,
    ADD CONSTRAINT run_result_matches_status CHECK ((status = 'succeeded') = (result IS NOT NULL)) NOT VALID;

ALTER TABLE run
    VALIDATE CONSTRAINT run_lease_matches_status,
    VALIDATE CONSTRAINT run_fenced_gateway_token_only_while_executing,
    VALIDATE CONSTRAINT run_attention_matches_status,
    VALIDATE CONSTRAINT run_failure_matches_status,
    VALIDATE CONSTRAINT run_fenced_gateway_claim_binding_required,
    VALIDATE CONSTRAINT run_finished_matches_status,
    VALIDATE CONSTRAINT run_result_matches_status;

CREATE INDEX run_active_gateway_grants ON run (application_id) WHERE gateway_fenced_token IS NOT NULL;
CREATE INDEX run_lease_expiry ON run (lease_expires_at) WHERE status = 'running';
CREATE INDEX run_workflow_active ON run (application_id) WHERE workflow_id IS NOT NULL AND status IN ('queued', 'running');
CREATE INDEX run_holds_capacity ON run (application_id) WHERE status IN ('queued', 'running', 'waiting_mcp_task');
CREATE UNIQUE INDEX run_one_active_per_session ON run (session_id)
    WHERE status IN ('queued', 'running', 'waiting_mcp_task', 'needs_attention');
CREATE INDEX run_parked ON run (attention_at) WHERE status = 'needs_attention';

CREATE TRIGGER run_assert_gateway_registration
BEFORE UPDATE OF status, gateway_registration_generation, gateway_fenced_token ON run
FOR EACH ROW EXECUTE FUNCTION assert_run_gateway_registration();

CREATE TRIGGER run_enforce_fenced_gateway_execution BEFORE UPDATE OF status ON run
FOR EACH ROW WHEN (NEW.gateway_version IS NOT NULL) EXECUTE FUNCTION enforce_run_fenced_gateway_execution();

CREATE CONSTRAINT TRIGGER settlement_run_terminal AFTER UPDATE ON run DEFERRABLE INITIALLY DEFERRED
FOR EACH ROW WHEN (OLD.status IS DISTINCT FROM NEW.status AND NEW.status IN ('succeeded', 'failed', 'cancelled', 'needs_attention'))
EXECUTE FUNCTION capture_settlement_transition();

CREATE TRIGGER run_clear_mcp_bearers AFTER UPDATE OF status ON run
FOR EACH ROW WHEN (NEW.status NOT IN ('queued', 'running', 'waiting_mcp_task') AND OLD.status IS DISTINCT FROM NEW.status)
EXECUTE FUNCTION clear_run_mcp_bearers();

CREATE TRIGGER run_clear_mcp_inputs AFTER UPDATE OF status ON run
FOR EACH ROW WHEN (NEW.status NOT IN ('queued', 'running', 'waiting_mcp_task') AND OLD.status IS DISTINCT FROM NEW.status)
EXECUTE FUNCTION clear_run_mcp_inputs();

CREATE TRIGGER run_clear_parked_turn AFTER UPDATE OF status ON run
FOR EACH ROW WHEN (NEW.status IN ('succeeded', 'failed', 'cancelled', 'needs_attention') AND OLD.status IS DISTINCT FROM NEW.status)
EXECUTE FUNCTION clear_run_parked_turn();

CREATE TRIGGER patina_run_capacity_release AFTER UPDATE OF lease_owner, box_preparation_id ON run
FOR EACH ROW WHEN ((OLD.lease_owner IS NOT NULL AND NEW.lease_owner IS NULL)
    OR (OLD.box_preparation_id IS NOT NULL AND NEW.box_preparation_id IS NULL AND NEW.status = 'queued'))
EXECUTE FUNCTION notify_patina_capacity_release();

CREATE TRIGGER patina_run_cancel_request AFTER UPDATE OF cancel_requested_at ON run
FOR EACH ROW WHEN (NEW.status = 'running' AND OLD.cancel_requested_at IS NULL AND NEW.cancel_requested_at IS NOT NULL)
EXECUTE FUNCTION notify_patina_run_cancel();

CREATE TRIGGER run_clear_terminal_steps AFTER UPDATE OF status ON run
FOR EACH ROW WHEN (NEW.status IN ('succeeded', 'failed', 'cancelled') AND OLD.status IS DISTINCT FROM NEW.status)
EXECUTE FUNCTION clear_terminal_run_steps();

CREATE TRIGGER run_guard_long_run_claim BEFORE UPDATE OF status ON run
FOR EACH ROW WHEN (OLD.long_run_control AND OLD.status = 'queued' AND NEW.status = 'running')
EXECUTE FUNCTION guard_long_run_claim();

CREATE TRIGGER run_clear_terminal_control AFTER UPDATE OF status ON run
FOR EACH ROW WHEN (NEW.status IN ('succeeded', 'failed', 'cancelled') AND OLD.status IS DISTINCT FROM NEW.status)
EXECUTE FUNCTION clear_terminal_run_control();

CREATE TRIGGER settle_terminal_model_call_credit AFTER UPDATE OF status ON run
FOR EACH ROW WHEN (NEW.status IN ('succeeded', 'failed', 'cancelled', 'needs_attention') AND OLD.status IS DISTINCT FROM NEW.status)
EXECUTE FUNCTION settle_terminal_model_call_credit();

CREATE TRIGGER release_abandoned_delegation AFTER UPDATE OF status, fence ON run
FOR EACH ROW WHEN (OLD.status = 'running' AND (NEW.status <> 'running' OR NEW.fence <> OLD.fence))
EXECUTE FUNCTION release_abandoned_delegation();

CREATE TRIGGER settle_unstarted_workflow_attempt AFTER UPDATE OF status ON run
FOR EACH ROW WHEN (NEW.workflow_id IS NOT NULL AND NEW.status IN ('succeeded', 'failed', 'cancelled', 'needs_attention'))
EXECUTE FUNCTION settle_unstarted_workflow_attempt();
