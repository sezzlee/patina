-- Live step runs already set paused_budget only for human input. The workflow
-- owns the shared remainder, including when there is no calling chat run.
ALTER TABLE workflow ADD COLUMN paused_budget interval;

-- Preserve an existing chat pause across the rollout. A direct workflow
-- already waiting starts pausing at cutover if its deadline is still live.
UPDATE workflow w
SET paused_budget = coalesce(
    (SELECT parent.paused_budget
     FROM workflow_call c JOIN run parent
       ON (parent.application_id, parent.id, parent.wait_generation) =
          (c.application_id, c.parent_run_id, c.wait_generation)
     WHERE (c.application_id, c.child_workflow_id) = (w.application_id, w.id)
       AND c.state = 'waiting'),
    CASE WHEN w.deadline_at > statement_timestamp()
         THEN w.deadline_at - statement_timestamp() END)
WHERE w.rust_owned AND w.status = 'running' AND EXISTS (
    SELECT FROM run r WHERE (r.application_id, r.workflow_id) = (w.application_id, w.id)
      AND r.status IN ('running', 'waiting_mcp_task') AND r.paused_budget IS NOT NULL
);

CREATE FUNCTION workflow_deadline(stored timestamptz, remaining interval,
                                  as_of timestamptz DEFAULT statement_timestamp())
RETURNS timestamptz LANGUAGE sql STABLE AS $$
    SELECT coalesce(as_of + remaining, stored)
$$;

-- The preceding release still calls the lookup by application and workflow id.
CREATE OR REPLACE FUNCTION workflow_deadline(app uuid, child uuid, stored timestamptz)
RETURNS timestamptz LANGUAGE sql STABLE AS $$
    SELECT workflow_deadline(stored, (SELECT w.paused_budget FROM workflow w
        WHERE (w.application_id, w.id) = (app, child)))
$$;

CREATE OR REPLACE FUNCTION propagate_workflow_pause() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    remaining interval;
    resumed_deadline timestamptz;
BEGIN
    -- Serialize branches before checking siblings in a fresh statement. A run
    -- with several questions clears its pause only after the last resolution.
    SELECT w.paused_budget INTO remaining FROM workflow w
    WHERE (w.application_id, w.id) = (NEW.application_id, NEW.workflow_id)
      AND w.rust_owned AND w.status = 'running'
    FOR NO KEY UPDATE;
    IF NOT FOUND THEN RETURN NULL; END IF;

    IF NEW.paused_budget IS NOT NULL AND NEW.status IN ('running', 'waiting_mcp_task') THEN
        IF remaining IS NOT NULL THEN RETURN NULL; END IF;
        UPDATE workflow SET paused_budget = deadline_at - statement_timestamp()
        WHERE (application_id, id) = (NEW.application_id, NEW.workflow_id)
          AND deadline_at > statement_timestamp()
        RETURNING paused_budget INTO remaining;
        IF NOT FOUND THEN RETURN NULL; END IF;
    ELSE
        IF remaining IS NULL OR EXISTS (
            SELECT FROM run r
            WHERE (r.application_id, r.workflow_id) = (NEW.application_id, NEW.workflow_id)
              AND r.status IN ('running', 'waiting_mcp_task') AND r.paused_budget IS NOT NULL
        ) THEN RETURN NULL; END IF;
        UPDATE workflow SET deadline_at = workflow_deadline(deadline_at, paused_budget, clock_timestamp()),
                            paused_budget = NULL, due_at = now()
        WHERE (application_id, id) = (NEW.application_id, NEW.workflow_id)
        RETURNING deadline_at, paused_budget INTO resumed_deadline, remaining;
    END IF;

    -- Mirror the workflow's clock for the existing parked-run expiry and
    -- recovery paths. Never add the wait duration a second time on delivery.
    UPDATE run parent SET paused_budget = remaining, execution_deadline_at = resumed_deadline
    FROM workflow_call c
    WHERE (c.application_id, c.child_workflow_id) = (NEW.application_id, NEW.workflow_id)
      AND (parent.application_id, parent.id, parent.wait_generation) =
          (c.application_id, c.parent_run_id, c.wait_generation)
      AND c.state = 'waiting' AND parent.status = 'waiting_mcp_task'
      AND parent.cancel_requested_at IS NULL;
    RETURN NULL;
END;
$$;
