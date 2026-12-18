-- Keep the existing waiting status, turn ledger and dispatch path.
ALTER TABLE run
    ADD COLUMN limit_wait jsonb,
    ADD COLUMN limit_continuation boolean NOT NULL DEFAULT false,
    ADD COLUMN delegated_provider_credit jsonb,
    ADD COLUMN limit_wait_at timestamptz,
    ADD COLUMN exhausted_scope uuid,
    ADD COLUMN limit_retry_at timestamptz,
    ADD COLUMN retry_provider boolean NOT NULL DEFAULT false,
    ADD COLUMN extra_model_calls bigint NOT NULL DEFAULT 0;

ALTER TABLE provider_limit_scope
    ADD COLUMN credit_exhausted_at timestamptz,
    ADD COLUMN subscription_reset_unknown boolean NOT NULL DEFAULT false;

CREATE TABLE run_resume (
    application_id uuid NOT NULL,
    run_id uuid NOT NULL,
    idempotency_key text NOT NULL,
    request jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (application_id, run_id, idempotency_key),
    FOREIGN KEY (application_id,run_id) REFERENCES run(application_id,id) ON DELETE CASCADE
);

-- Older workers cannot account for resume grants. As with long_run_control,
-- let them claim ordinary runs while upgraded workers take continuations.
CREATE FUNCTION guard_limit_continuation() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF current_setting('patina.limit_waits', true) IS DISTINCT FROM 'on' THEN
        RETURN NULL;
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER guard_limit_continuation BEFORE UPDATE OF status ON run
FOR EACH ROW WHEN (OLD.limit_continuation AND OLD.status='queued' AND NEW.status='running')
EXECUTE FUNCTION guard_limit_continuation();

-- An operator pause must not use up the separate human input allowance.
CREATE OR REPLACE TRIGGER accumulate_run_input_wait BEFORE UPDATE OF paused_budget ON run
FOR EACH ROW WHEN (NEW.execution_node_id IS NULL AND NEW.limit_wait IS NULL AND OLD.limit_wait IS NULL
    AND ((OLD.paused_budget IS NULL) <> (NEW.paused_budget IS NULL)))
EXECUTE FUNCTION accumulate_input_wait();

-- The admitted ceiling and reservation remain immutable. Only a matching
-- increase in granted and free units can expand an existing root allocation.
ALTER TABLE execution_allocation ADD COLUMN resume_grant bigint NOT NULL DEFAULT 0;
CREATE OR REPLACE FUNCTION check_execution_allocation() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    item execution_allocation;
    parent uuid;
    reserved bigint;
BEGIN
    item := coalesce(NEW,OLD);
    IF TG_OP='UPDATE' AND (NEW.application_id,NEW.root_id,NEW.node_id,NEW.dimension,NEW.mode,NEW.ceiling-NEW.resume_grant)
        IS DISTINCT FROM (OLD.application_id,OLD.root_id,OLD.node_id,OLD.dimension,OLD.mode,OLD.ceiling-OLD.resume_grant) THEN
        RAISE EXCEPTION 'immutable allocation identity' USING ERRCODE = 'check_violation';
    END IF;
    IF TG_OP='UPDATE' AND NEW.resume_grant IS DISTINCT FROM OLD.resume_grant AND
       (NEW.node_id <> NEW.root_id OR NEW.dimension NOT IN ('credit','model_attempts','model_turns')
        OR NEW.resume_grant < OLD.resume_grant OR NEW.granted-OLD.granted <> NEW.resume_grant-OLD.resume_grant
        OR NEW.free-OLD.free <> NEW.resume_grant-OLD.resume_grant) THEN
        RAISE EXCEPTION 'invalid resume grant' USING ERRCODE = 'check_violation';
    END IF;
    SELECT reserved_credit INTO reserved FROM execution_root
      WHERE (application_id,id)=(item.application_id,item.root_id) FOR NO KEY UPDATE;
    IF item.node_id=item.root_id AND item.dimension='credit' AND item.ceiling - item.resume_grant > reserved THEN
        RAISE EXCEPTION 'allocation exceeds root reservation' USING ERRCODE = 'check_violation';
    END IF;
    SELECT parent_id INTO parent FROM execution_node
      WHERE (application_id,root_id,id)=(item.application_id,item.root_id,item.node_id);
    IF parent IS NOT NULL THEN
        PERFORM check_allocation_children(item.application_id,item.root_id,parent,item.dimension);
    END IF;
    PERFORM check_allocation_children(item.application_id,item.root_id,item.node_id,item.dimension);
    RETURN NULL;
END;
$$;

-- Cancellation or expiry of the last blocked run leaves no resume action
-- available. Allow the next queued run to probe that credential.
CREATE FUNCTION clear_limit_wait() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF OLD.exhausted_scope IS NOT NULL THEN
        PERFORM id FROM provider_limit_scope WHERE id=OLD.exhausted_scope FOR NO KEY UPDATE;
        UPDATE provider_limit_scope SET credit_exhausted_at=NULL
        WHERE id=OLD.exhausted_scope AND NOT EXISTS (
            SELECT FROM run WHERE status='waiting_mcp_task' AND limit_wait IS NOT NULL
              AND exhausted_scope=OLD.exhausted_scope AND id<>OLD.id);
    END IF;
    NEW.limit_wait := NULL;
    NEW.limit_wait_at := NULL;
    NEW.limit_retry_at := NULL;
    NEW.exhausted_scope := NULL;
    RETURN NEW;
END;
$$;
CREATE TRIGGER clear_terminal_limit_wait BEFORE UPDATE OF status ON run
FOR EACH ROW WHEN (OLD.limit_wait IS NOT NULL AND NEW.status IN ('failed','cancelled','succeeded'))
EXECUTE FUNCTION clear_limit_wait();
