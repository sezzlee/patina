-- Parent cancellation owns the parent run and then its call. It must never
-- lock the child workflow, even indirectly through a foreign key. The driver
-- consumes the intent independently of parent/call retention.
CREATE TABLE workflow_cancel_intent (
    application_id uuid NOT NULL,
    workflow_id uuid NOT NULL,
    requested_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (application_id, workflow_id)
);

CREATE OR REPLACE FUNCTION cancel_workflow_calls() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    WITH stopped AS (
        UPDATE workflow_call SET state='abandoned',completed_at=clock_timestamp()
        WHERE application_id=NEW.application_id AND parent_run_id=NEW.id AND state IN ('waiting','ready')
        RETURNING application_id,child_workflow_id
    )
    INSERT INTO workflow_cancel_intent(application_id,workflow_id)
    SELECT application_id,child_workflow_id FROM stopped WHERE child_workflow_id IS NOT NULL
    ON CONFLICT DO NOTHING;
    RETURN NULL;
END;
$$;

-- A resumed step cannot be dispatched in the gap before the driver moves
-- the request to workflow.cancel_requested_at in one transaction.
CREATE FUNCTION workflow_cancel_pending(app uuid, child uuid) RETURNS boolean
LANGUAGE sql STABLE AS $$
    SELECT EXISTS(SELECT FROM workflow_cancel_intent
                  WHERE application_id=app AND workflow_id=child)
$$;
