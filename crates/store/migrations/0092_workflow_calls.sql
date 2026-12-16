ALTER TABLE run_agent_checkpoint ADD COLUMN rejected_call_id uuid, ADD COLUMN sealed_rejection text;

CREATE TABLE workflow_call (
    application_id uuid NOT NULL,
    parent_run_id uuid NOT NULL,
    tool_call_id uuid NOT NULL,
    wait_generation uuid NOT NULL,
    child_workflow_id uuid,
    purged_workflow_id uuid,
    FOREIGN KEY(application_id,child_workflow_id) REFERENCES workflow(application_id,id) ON DELETE SET NULL (child_workflow_id),
    target_digest text NOT NULL,
    reserved_attempts integer NOT NULL,
    request_digest text NOT NULL,
    sealed_outcome text,
    state text NOT NULL DEFAULT 'waiting' CHECK(state IN ('waiting','ready','consumed','abandoned')),
    created_at timestamptz NOT NULL DEFAULT now(),
    completed_at timestamptz,
    PRIMARY KEY(application_id,parent_run_id,tool_call_id),
    UNIQUE(application_id,child_workflow_id),
    FOREIGN KEY(application_id,parent_run_id) REFERENCES run(application_id,id) ON DELETE CASCADE
);
CREATE INDEX workflow_call_pending ON workflow_call(application_id,child_workflow_id) WHERE state='waiting';
CREATE OR REPLACE FUNCTION parked_tool_call(app uuid, owner_run uuid) RETURNS uuid LANGUAGE sql STABLE AS $$
    SELECT COALESCE(
        (SELECT c.tool_call_id FROM workflow_call c JOIN run r
           ON (r.application_id,r.id,r.wait_generation)=(c.application_id,c.parent_run_id,c.wait_generation)
         WHERE (r.application_id,r.id)=(app,owner_run) AND c.state IN ('waiting','ready')),
        (SELECT rejected_call_id FROM run_agent_checkpoint WHERE (application_id,run_id)=(app,owner_run)),
        (SELECT box_wait_tool_call_id FROM run WHERE (application_id,id) = (app,owner_run)),
        (SELECT tool_call_id FROM run_mcp_task
         WHERE (application_id, run_id) = (app, owner_run) AND phase IN ('working', 'ready')),
        (SELECT i.tool_call_id FROM run r JOIN run_input i
           ON (i.application_id, i.run_id, i.wait_generation) = (r.application_id, r.id, r.wait_generation)
         WHERE (r.application_id, r.id) = (app, owner_run) AND r.sealed_continuation IS NOT NULL
         LIMIT 1)
    )
$$;

CREATE FUNCTION cancel_workflow_calls() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    WITH stopped AS (
        UPDATE workflow_call SET state='abandoned',completed_at=clock_timestamp()
        WHERE application_id=NEW.application_id AND parent_run_id=NEW.id AND state IN ('waiting','ready')
        RETURNING application_id,child_workflow_id
    )
    UPDATE workflow w SET cancel_requested_at=coalesce(w.cancel_requested_at,now()),due_at=now()
    FROM stopped WHERE (w.application_id,w.id)=(stopped.application_id,stopped.child_workflow_id)
      AND w.status='running';
    RETURN NULL;
END;
$$;
CREATE TRIGGER cancel_workflow_calls AFTER UPDATE OF status,cancel_requested_at ON run
FOR EACH ROW WHEN (OLD.wait_generation IS NOT NULL AND (NEW.cancel_requested_at IS NOT NULL
  OR NEW.status NOT IN ('running','waiting_mcp_task','queued'))) EXECUTE FUNCTION cancel_workflow_calls();

-- Keep the correlation id for the completion event even after an exceptional
-- purge. The normal retention path leaves waiting and ready children alone.
CREATE FUNCTION workflow_child_purged() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    NEW.purged_workflow_id := OLD.child_workflow_id;
    RETURN NEW;
END;
$$;
CREATE TRIGGER workflow_child_purged BEFORE UPDATE OF child_workflow_id ON workflow_call
FOR EACH ROW WHEN (NEW.child_workflow_id IS NULL AND OLD.child_workflow_id IS NOT NULL)
EXECUTE FUNCTION workflow_child_purged();

-- The parent run owns the remaining budget. A step can have multiple inputs,
-- and several steps can wait concurrently. Serialize changes on the parent.
CREATE FUNCTION propagate_workflow_pause() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    parent uuid;
    deadline timestamptz;
BEGIN
    SELECT r.id INTO parent FROM workflow_call c JOIN run r
      ON (r.application_id,r.id,r.wait_generation)=(c.application_id,c.parent_run_id,c.wait_generation)
      WHERE (c.application_id,c.child_workflow_id)=(NEW.application_id,NEW.workflow_id)
        AND c.state='waiting' AND r.status='waiting_mcp_task' AND r.cancel_requested_at IS NULL
      FOR NO KEY UPDATE OF r;
    IF NOT FOUND THEN RETURN NULL; END IF;

    IF NEW.paused_budget IS NOT NULL AND NEW.status IN ('running','waiting_mcp_task') THEN
        UPDATE run SET paused_budget=execution_deadline_at-statement_timestamp(), execution_deadline_at=NULL
        WHERE application_id=NEW.application_id AND id=parent AND execution_deadline_at>statement_timestamp();
    ELSIF NOT EXISTS (
        SELECT FROM run WHERE application_id=NEW.application_id AND workflow_id=NEW.workflow_id
        AND status IN ('running','waiting_mcp_task') AND paused_budget IS NOT NULL
    ) THEN
        UPDATE run SET execution_deadline_at=clock_timestamp()+paused_budget, paused_budget=NULL
        WHERE application_id=NEW.application_id AND id=parent AND paused_budget IS NOT NULL
        RETURNING execution_deadline_at INTO deadline;
        IF FOUND THEN
            UPDATE workflow SET deadline_at=deadline, due_at=now()
            WHERE application_id=NEW.application_id AND id=NEW.workflow_id AND status='running';
        END IF;
    END IF;
    RETURN NULL;
END;
$$;
CREATE TRIGGER propagate_workflow_pause AFTER UPDATE OF paused_budget,status ON run
FOR EACH ROW WHEN (NEW.workflow_id IS NOT NULL AND
    (OLD.paused_budget IS DISTINCT FROM NEW.paused_budget OR
     (OLD.paused_budget IS NOT NULL AND NEW.status NOT IN ('running','waiting_mcp_task'))))
EXECUTE FUNCTION propagate_workflow_pause();

CREATE FUNCTION workflow_deadline(app uuid, child uuid, stored timestamptz)
RETURNS timestamptz LANGUAGE sql STABLE AS $$
    SELECT coalesce((SELECT statement_timestamp()+r.paused_budget FROM workflow_call c JOIN run r
        ON (r.application_id,r.id,r.wait_generation)=(c.application_id,c.parent_run_id,c.wait_generation)
        WHERE (c.application_id,c.child_workflow_id)=(app,child) AND c.state='waiting'), stored)
$$;
