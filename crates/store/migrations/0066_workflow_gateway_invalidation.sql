CREATE OR REPLACE FUNCTION public.invalidate_gateway_grants(app_id uuid, current_generation bigint) RETURNS void
    LANGUAGE plpgsql
    AS $$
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
      AND (r.gateway_token IS NOT NULL OR r.gateway_fenced_token IS NOT NULL
        OR (r.work_id IS NOT NULL AND r.gateway_version IS NOT NULL))
    ORDER BY r.id
    FOR NO KEY UPDATE OF r
  ), stopped AS (
    UPDATE run r SET
      status = CASE WHEN due.unresolved THEN 'needs_attention'::run_status
                    ELSE 'failed'::run_status END,
      gateway_token = NULL,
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

  UPDATE run r SET gateway_token = NULL, gateway_fenced_token = NULL,
    cancel_requested_at = CASE
      WHEN r.gateway_registration_generation IS NULL OR r.gateway_token IS NOT NULL
      THEN COALESCE(r.cancel_requested_at, now()) ELSE r.cancel_requested_at END
  WHERE r.application_id = app_id AND r.gateway_registration_generation IS DISTINCT FROM current_generation
    AND (r.gateway_token IS NOT NULL OR r.gateway_fenced_token IS NOT NULL);

  WITH failed AS (
    UPDATE workflow w SET
      status = 'failed', gateway_fenced_token = NULL, gateway_token_digest = NULL,
      failure = '{"code":"tool_gateway_unavailable","message":"The gateway registration changed."}'::jsonb,
      finished_at = now(), due_at = NULL, updated_at = greatest(w.updated_at, now()),
      last_event_seq = w.last_event_seq + 1
    WHERE w.application_id = app_id AND w.rust_owned AND w.status = 'running'
      AND w.gateway_fenced_token IS NOT NULL
      AND w.gateway_registration_generation IS DISTINCT FROM current_generation
    RETURNING w.application_id, w.id, w.last_event_seq, w.failure, w.finished_at
  )
  INSERT INTO workflow_event (application_id, workflow_id, seq, type, payload, created_at)
  SELECT application_id, id, last_event_seq, 'workflow.failed', jsonb_build_object('failure', failure), finished_at
  FROM failed;
END;
$$;
