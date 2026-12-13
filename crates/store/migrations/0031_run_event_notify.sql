CREATE FUNCTION notify_patina_run_events() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    PERFORM pg_notify('patina_run_event', run_id::text)
      FROM (SELECT DISTINCT run_id FROM inserted_events) AS runs;
    RETURN NULL;
END;
$$;

CREATE TRIGGER patina_run_event_insert
AFTER INSERT ON run_event
REFERENCING NEW TABLE AS inserted_events
FOR EACH STATEMENT EXECUTE FUNCTION notify_patina_run_events();

CREATE FUNCTION notify_patina_outbox_dispatch() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    PERFORM pg_notify('patina_dispatch', run_id::text)
      FROM (SELECT DISTINCT run_id FROM inserted_outbox WHERE topic = 'run.dispatch') AS runs;
    RETURN NULL;
END;
$$;

CREATE TRIGGER patina_outbox_dispatch_insert
AFTER INSERT ON outbox
REFERENCING NEW TABLE AS inserted_outbox
FOR EACH STATEMENT EXECUTE FUNCTION notify_patina_outbox_dispatch();

CREATE FUNCTION notify_patina_capacity_release() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    PERFORM pg_notify('patina_dispatch', '');
    RETURN NULL;
END;
$$;

CREATE FUNCTION notify_patina_provider_permit_release() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF EXISTS (SELECT 1 FROM released_permits) THEN
        PERFORM pg_notify('patina_dispatch', '');
    END IF;
    RETURN NULL;
END;
$$;

CREATE TRIGGER patina_provider_permit_release
AFTER DELETE ON provider_run_permit
REFERENCING OLD TABLE AS released_permits
FOR EACH STATEMENT EXECUTE FUNCTION notify_patina_provider_permit_release();

CREATE TRIGGER patina_run_capacity_release
AFTER UPDATE OF lease_owner, box_preparation_id ON run
FOR EACH ROW WHEN (
    (OLD.lease_owner IS NOT NULL AND NEW.lease_owner IS NULL)
    OR (OLD.box_preparation_id IS NOT NULL AND NEW.box_preparation_id IS NULL AND NEW.status = 'queued')
)
EXECUTE FUNCTION notify_patina_capacity_release();

CREATE FUNCTION notify_patina_run_cancel() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    PERFORM pg_notify('patina_run_cancel', NEW.id::text);
    RETURN NULL;
END;
$$;

CREATE TRIGGER patina_run_cancel_request
AFTER UPDATE OF cancel_requested_at ON run
FOR EACH ROW WHEN (
    NEW.status = 'running' AND OLD.cancel_requested_at IS NULL AND NEW.cancel_requested_at IS NOT NULL
)
EXECUTE FUNCTION notify_patina_run_cancel();
