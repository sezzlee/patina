ALTER TABLE run
    ADD COLUMN box_wait_tool_call_id uuid,
    ADD COLUMN box_wait_fence integer,
    ADD COLUMN box_resume_consumed boolean NOT NULL DEFAULT false,
    ADD COLUMN box_demanded_at timestamptz,
    ADD COLUMN box_opened_at timestamptz,
    ADD COLUMN box_attached_fence integer,
    ADD CONSTRAINT box_wait_generation CHECK (box_wait_tool_call_id IS NULL OR
        (box_wait_fence IS NOT NULL AND wait_generation IS NOT NULL AND box_demanded_at IS NOT NULL)) NOT VALID;

CREATE FUNCTION clear_finished_box_wait() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    NEW.box_wait_tool_call_id := NULL;
    NEW.box_wait_fence := NULL;
    NEW.box_resume_consumed := false;
    NEW.wait_generation := NULL;
    NEW.box_preparation_id := NULL;
    NEW.box_preparation_expires_at := NULL;
    RETURN NEW;
END;
$$;
CREATE TRIGGER clear_finished_box_wait BEFORE UPDATE OF status ON run
FOR EACH ROW WHEN (OLD.box_wait_tool_call_id IS NOT NULL AND NEW.status NOT IN ('running','queued','waiting_mcp_task'))
EXECUTE FUNCTION clear_finished_box_wait();

CREATE OR REPLACE FUNCTION parked_tool_call(app uuid, owner_run uuid) RETURNS uuid LANGUAGE sql STABLE AS $$
    SELECT COALESCE(
        (SELECT box_wait_tool_call_id FROM run WHERE (application_id,id) = (app,owner_run)),
        (SELECT tool_call_id FROM run_mcp_task
         WHERE (application_id, run_id) = (app, owner_run) AND phase IN ('working', 'ready')),
        (SELECT i.tool_call_id FROM run r JOIN run_input i
           ON (i.application_id, i.run_id, i.wait_generation) = (r.application_id, r.id, r.wait_generation)
         WHERE (r.application_id, r.id) = (app, owner_run) AND r.sealed_continuation IS NOT NULL
         LIMIT 1)
    )
$$;

CREATE OR REPLACE FUNCTION invalidate_gateway_grants(app_id uuid, current_generation bigint)
RETURNS void
LANGUAGE plpgsql AS $$
BEGIN
  WITH due AS (
    SELECT r.application_id, r.id, parked_tool_call(r.application_id, r.id) AS tool_call_id,
      EXISTS (SELECT FROM gateway_operation o
              WHERE (o.application_id, o.run_id) = (r.application_id, r.id)
                AND o.state = 'task_pending') AS unresolved
    FROM run r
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
