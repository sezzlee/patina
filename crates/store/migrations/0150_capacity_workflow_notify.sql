CREATE FUNCTION notify_patina_box_capacity() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    PERFORM pg_notify('patina_box_capacity', NEW.instance_id::text);
    IF NEW.box_capacity_available AND OLD.box_capacity_available IS NOT TRUE THEN
        PERFORM pg_notify('patina_dispatch', '');
    END IF;
    RETURN NULL;
END;
$$;

CREATE TRIGGER patina_box_capacity_changed
AFTER UPDATE OF box_host_sample, box_capacity_available, box_max_run_ms, box_named_network
ON worker_registration FOR EACH ROW WHEN (
    OLD.box_host_sample IS DISTINCT FROM NEW.box_host_sample
    OR OLD.box_capacity_available IS DISTINCT FROM NEW.box_capacity_available
    OR OLD.box_max_run_ms IS DISTINCT FROM NEW.box_max_run_ms
    OR OLD.box_named_network IS DISTINCT FROM NEW.box_named_network
)
EXECUTE FUNCTION notify_patina_box_capacity();

CREATE FUNCTION notify_patina_workflow() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    PERFORM pg_notify('patina_workflow', '');
    RETURN NULL;
END;
$$;

CREATE TRIGGER patina_workflow_created AFTER INSERT ON workflow
FOR EACH ROW WHEN (NEW.rust_owned AND NEW.status = 'running')
EXECUTE FUNCTION notify_patina_workflow();

CREATE TRIGGER patina_workflow_resumed
AFTER UPDATE OF paused_budget, status, cancel_requested_at ON workflow
FOR EACH ROW WHEN (NEW.rust_owned AND NEW.status = 'running' AND (
    OLD.status IS DISTINCT FROM NEW.status
    OR (OLD.paused_budget IS NOT NULL AND NEW.paused_budget IS NULL)
    OR (OLD.cancel_requested_at IS NULL AND NEW.cancel_requested_at IS NOT NULL)
))
EXECUTE FUNCTION notify_patina_workflow();

-- A granted resume can leave an already-due timestamp unchanged. Ordinary
-- driver rescheduling also writes due_at and should not wake every worker.
CREATE TRIGGER patina_workflow_grant AFTER INSERT ON execution_resume
FOR EACH ROW WHEN (NOT NEW.waiting_on_credit)
EXECUTE FUNCTION notify_patina_workflow();

CREATE TRIGGER patina_workflow_cancel_intent AFTER INSERT ON workflow_cancel_intent
FOR EACH ROW EXECUTE FUNCTION notify_patina_workflow();

-- Taking the workflow lock here would invert the driver's workflow → run order.
CREATE FUNCTION notify_patina_workflow_step() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    PERFORM pg_notify('patina_workflow', NEW.id::text);
    RETURN NULL;
END;
$$;

CREATE TRIGGER patina_workflow_step_finished AFTER UPDATE OF status ON run
FOR EACH ROW WHEN (NEW.workflow_id IS NOT NULL AND OLD.status IS DISTINCT FROM NEW.status
    AND NEW.status IN ('succeeded', 'failed', 'cancelled', 'needs_attention'))
EXECUTE FUNCTION notify_patina_workflow_step();
