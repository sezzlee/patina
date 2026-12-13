-- A run whose external MCP tool call became a task parks: it gives back its worker slot,
-- provider permits and sandbox, keeps its session, gateway token and place in the
-- application's quotas, and is queued again once the task has something for it (phase E.6).

-- The run's whole execution budget, fixed by its first claim so parking does not stop the clock.
ALTER TABLE run ADD COLUMN execution_deadline_at timestamptz;

ALTER TABLE run
    DROP CONSTRAINT run_fenced_gateway_token_only_while_executing,
    ADD CONSTRAINT run_fenced_gateway_token_only_while_executing CHECK (
        gateway_fenced_token IS NULL
        OR status IN ('queued', 'running', 'waiting_approval', 'waiting_mcp_task', 'recovering')),
    DROP CONSTRAINT run_gateway_token_only_while_executing,
    ADD CONSTRAINT run_gateway_token_only_while_executing CHECK (
        gateway_token IS NULL
        OR status IN ('queued', 'running', 'waiting_approval', 'waiting_mcp_task', 'recovering'));

DROP INDEX run_holds_capacity;
CREATE INDEX run_holds_capacity ON run (application_id)
    WHERE status IN ('queued', 'running', 'waiting_approval', 'waiting_mcp_task', 'recovering');

DROP INDEX run_one_active_per_session;
CREATE UNIQUE INDEX run_one_active_per_session ON run (session_id)
    WHERE status IN ('queued', 'running', 'waiting_approval', 'waiting_mcp_task', 'recovering',
                     'needs_attention');

CREATE OR REPLACE FUNCTION public.enforce_run_fenced_gateway_execution() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
  IF NEW.status = 'running' AND NEW.gateway_claim_binding IS NULL THEN
    RAISE EXCEPTION 'A fenced gateway run requires a compatible worker claim'
      USING ERRCODE = 'check_violation';
  END IF;
  IF NEW.status NOT IN ('queued', 'running', 'waiting_approval', 'waiting_mcp_task', 'recovering') THEN
    NEW.gateway_fenced_token := NULL;
  END IF;
  RETURN NEW;
END;
$$;

DROP TRIGGER run_clear_mcp_bearers ON run;
CREATE TRIGGER run_clear_mcp_bearers
AFTER UPDATE OF status ON run
FOR EACH ROW
WHEN (NEW.status NOT IN ('queued', 'running', 'waiting_approval', 'waiting_mcp_task', 'recovering')
      AND OLD.status IS DISTINCT FROM NEW.status)
EXECUTE FUNCTION clear_run_mcp_bearers();

DROP TRIGGER run_clear_mcp_inputs ON run;
CREATE TRIGGER run_clear_mcp_inputs
AFTER UPDATE OF status ON run
FOR EACH ROW
WHEN (NEW.status NOT IN ('queued', 'running', 'waiting_approval', 'waiting_mcp_task', 'recovering')
      AND OLD.status IS DISTINCT FROM NEW.status)
EXECUTE FUNCTION clear_run_mcp_inputs();

-- An approved write whose result now comes only through its task.
ALTER TABLE gateway_operation
    DROP CONSTRAINT gateway_operation_state_known,
    ADD CONSTRAINT gateway_operation_state_known
        CHECK (state IN ('pending', 'sent', 'task_pending', 'succeeded', 'failed'));

CREATE INDEX gateway_operation_task_pending ON gateway_operation (application_id, run_id)
    WHERE state = 'task_pending';

-- The parked turn, sealed to its run.
CREATE TABLE run_agent_checkpoint (
    application_id uuid NOT NULL,
    run_id uuid NOT NULL,
    fence integer NOT NULL CHECK (fence > 0),
    sealed_state text NOT NULL CHECK (sealed_state ~ '^v1\.'),
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (application_id, run_id),
    FOREIGN KEY (application_id, run_id) REFERENCES run (application_id, id) ON DELETE CASCADE
);

-- The one task a parked run waits on. A worker's task supervisor polls a `working` task under a
-- claim; `ready` holds what the task produced until the resumed run takes it; `cancelling` is
-- the task of a run that ended while it worked, which the supervisor asks the server to cancel
-- once before forgetting it.
CREATE TABLE run_mcp_task (
    application_id uuid NOT NULL,
    run_id uuid NOT NULL,
    tool_call_id uuid NOT NULL,
    server_id uuid NOT NULL,
    -- The address the task was created at; it is only ever polled there.
    server_url text NOT NULL,
    operation_id uuid REFERENCES gateway_operation (id) ON DELETE CASCADE,
    phase text NOT NULL CHECK (phase IN ('working', 'ready', 'cancelling')),
    sealed_task_id text NOT NULL CHECK (sealed_task_id ~ '^v1\.'),
    sealed_outcome text CHECK (sealed_outcome ~ '^v1\.'),
    expires_at timestamptz,
    next_poll_at timestamptz NOT NULL,
    poll_failures smallint NOT NULL DEFAULT 0 CHECK (poll_failures >= 0),
    claim_owner text,
    claim_until timestamptz,
    claim_generation bigint NOT NULL DEFAULT 0 CHECK (claim_generation >= 0),
    last_progress_at timestamptz,
    -- The round of questions put to the end user and not yet sent back, the rounds asked, and
    -- the request keys already answered, which a later poll does not ask again.
    input_ids uuid[] NOT NULL DEFAULT '{}',
    answer_update_pending boolean NOT NULL DEFAULT false,
    input_rounds smallint NOT NULL DEFAULT 0 CHECK (input_rounds BETWEEN 0 AND 4),
    answered_keys text[] NOT NULL DEFAULT '{}',
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (application_id, run_id),
    FOREIGN KEY (application_id, run_id) REFERENCES run (application_id, id) ON DELETE CASCADE,
    FOREIGN KEY (application_id, server_id) REFERENCES mcp_server (application_id, id) ON DELETE CASCADE,
    CHECK ((claim_owner IS NULL) = (claim_until IS NULL)),
    CHECK ((phase = 'ready') = (sealed_outcome IS NOT NULL))
);

CREATE INDEX run_mcp_task_due ON run_mcp_task (next_poll_at) WHERE phase IN ('working', 'cancelling');
CREATE INDEX run_mcp_task_operation ON run_mcp_task (operation_id) WHERE operation_id IS NOT NULL;

-- A run that can no longer execute forgets its parked turn in the same statement. A working task
-- whose server uses an OAuth connection is kept, without its operation, for at most five minutes
-- so it can be cancelled; a caller-bearer task cannot be cancelled once the bearer is cleared.
CREATE FUNCTION clear_run_parked_turn() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    DELETE FROM run_agent_checkpoint WHERE (application_id, run_id) = (NEW.application_id, NEW.id);
    DELETE FROM run_mcp_task t
     WHERE (t.application_id, t.run_id) = (NEW.application_id, NEW.id)
       AND (t.phase = 'ready'
            OR (t.phase = 'working'
                AND NOT EXISTS (
                    SELECT FROM run_mcp_server m
                     WHERE (m.application_id, m.run_id, m.server_id)
                         = (t.application_id, t.run_id, t.server_id)
                       AND m.connection_id IS NOT NULL)));
    UPDATE run_mcp_task
       SET phase = 'cancelling', operation_id = NULL, next_poll_at = clock_timestamp(),
           expires_at = LEAST(COALESCE(expires_at, 'infinity'), clock_timestamp() + interval '5 minutes'),
           claim_owner = NULL, claim_until = NULL
     WHERE (application_id, run_id) = (NEW.application_id, NEW.id) AND phase = 'working';
    RETURN NULL;
END;
$$;

CREATE TRIGGER run_clear_parked_turn
AFTER UPDATE OF status ON run
FOR EACH ROW
WHEN (NEW.status IN ('succeeded', 'failed', 'cancelled', 'needs_attention')
      AND OLD.status IS DISTINCT FROM NEW.status)
EXECUTE FUNCTION clear_run_parked_turn();

-- End parked runs alongside queued runs when a gateway registration rotates, closing any open
-- parked tool call and keeping an unresolved write in needs_attention.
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
END;
$$;
