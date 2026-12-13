ALTER TABLE workflow_credit_reservation
    DROP CONSTRAINT workflow_credit_reservation_application_id_workflow_id_fkey;

ALTER TABLE credit_reservation ADD COLUMN workflow_id uuid;

CREATE FUNCTION own_workflow_credit() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'INSERT' THEN
        SELECT r.workflow_id INTO NEW.workflow_id FROM run r
        WHERE (r.application_id, r.id) = (NEW.application_id, NEW.run_id);
    ELSIF NEW.workflow_id IS DISTINCT FROM OLD.workflow_id THEN
        RAISE EXCEPTION 'credit ownership is immutable';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER own_workflow_credit BEFORE INSERT OR UPDATE OF workflow_id ON credit_reservation
FOR EACH ROW EXECUTE FUNCTION own_workflow_credit();

CREATE FUNCTION refundable_attempt_credit(reservation credit_reservation) RETURNS bigint
LANGUAGE sql STABLE AS $$
    SELECT CASE WHEN reservation.status IN ('reserved', 'executing') AND NOT reservation.per_call_accounting
        THEN greatest(0, reservation.max_charge - COALESCE((SELECT credits FROM credit_usage_total(reservation)), 0))::bigint
        ELSE 0 END;
$$;

CREATE OR REPLACE FUNCTION settle_unstarted_workflow_attempt() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    reservation credit_reservation;
BEGIN
    SELECT * INTO reservation FROM credit_reservation c
    WHERE (c.application_id, c.run_id, c.workflow_id) = (NEW.application_id, NEW.id, NEW.workflow_id)
      AND c.status = 'executing' AND NOT c.per_call_accounting
      AND NOT EXISTS (SELECT FROM operator_model_call mc WHERE (mc.application_id, mc.run_id) =
                      (NEW.application_id, NEW.id))
      AND NOT EXISTS (SELECT FROM credit_observation obs WHERE (obs.application_id, obs.tenant_id, obs.run_id) =
                      (c.application_id, c.tenant_id, c.run_id));
    IF FOUND THEN
        PERFORM 1 FROM credit_budget WHERE (application_id, tenant_id, period_start) =
            (reservation.application_id, reservation.tenant_id, reservation.period_start) FOR NO KEY UPDATE;
        PERFORM settle_credit_reservation(reservation, 'settled', 0, 0);
    END IF;
    RETURN NULL;
END;
$$;
CREATE OR REPLACE TRIGGER settle_unstarted_workflow_attempt AFTER UPDATE OF status ON run FOR EACH ROW
WHEN (NEW.workflow_id IS NOT NULL AND NEW.status IN ('succeeded','failed','cancelled','needs_attention'))
EXECUTE FUNCTION settle_unstarted_workflow_attempt();
