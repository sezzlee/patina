-- Readiness is separate from policy selection. A draining worker may still
-- write. Missing advertisements, malformed capabilities and an empty fleet
-- cannot establish readiness.
CREATE FUNCTION worker_supports_policy(adapters jsonb, policy text) RETURNS boolean
LANGUAGE sql IMMUTABLE AS $$
    SELECT coalesce(adapters->'patina' @> jsonb_build_object(
        'executionPolicyVersions', jsonb_build_array(policy),
        'maintenancePolicyVersions', jsonb_build_array(policy)), false)
$$;

CREATE FUNCTION execution_policy_fleet_ready(policy text) RETURNS boolean
LANGUAGE sql STABLE AS $$
    SELECT coalesce(bool_and(worker_supports_policy(adapters,policy)),false)
    FROM worker_registration WHERE expires_at > statement_timestamp()
$$;

-- The enabling migration must lock worker_registration, check readiness and
-- enable this guard in the same transaction. It stays disabled during expand.
CREATE FUNCTION require_ledger_worker() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.expires_at > statement_timestamp() AND NOT worker_supports_policy(NEW.adapters,'root-ledger-v1') THEN
        RAISE EXCEPTION 'incompatible execution policy capabilities' USING ERRCODE = 'check_violation';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER require_ledger_worker BEFORE INSERT OR UPDATE OF adapters,expires_at ON worker_registration
    FOR EACH ROW EXECUTE FUNCTION require_ledger_worker();
ALTER TABLE worker_registration DISABLE TRIGGER require_ledger_worker;

-- Team jobs and credit records outlive run retention. Mark them independently
-- so a missing run never makes ledger work eligible for legacy maintenance.
ALTER TABLE team_job ADD COLUMN execution_root_id uuid, ADD COLUMN execution_node_id uuid;
ALTER TABLE credit_reservation ADD COLUMN ledger_projection boolean NOT NULL DEFAULT false;
ALTER TABLE model_call_credit ADD COLUMN ledger_projection boolean NOT NULL DEFAULT false;

CREATE OR REPLACE FUNCTION expire_credit_reviews(batch_size integer, app uuid, policies text[]) RETURNS void
    LANGUAGE plpgsql
    AS $$
DECLARE
    candidate record;
    reservation credit_reservation;
BEGIN
    FOR candidate IN
        SELECT * FROM (
            SELECT application_id, tenant_id, period_start, run_id FROM credit_reservation
            WHERE NOT ledger_projection AND (app IS NULL OR application_id = app)
              AND NOT EXISTS (SELECT FROM run r WHERE (r.application_id,r.id)=(credit_reservation.application_id,credit_reservation.run_id)
                              AND NOT (r.execution_policy_version = ANY(policies)))
              AND status = 'pending' AND review_at <= statement_timestamp()
            ORDER BY review_at, application_id, tenant_id, run_id LIMIT batch_size
        ) due ORDER BY application_id, tenant_id, period_start, run_id
    LOOP
        PERFORM 1 FROM credit_budget
        WHERE (application_id, tenant_id, period_start) =
              (candidate.application_id, candidate.tenant_id, candidate.period_start) FOR NO KEY UPDATE SKIP LOCKED;
        IF NOT FOUND THEN
            CONTINUE;
        END IF;
        SELECT * INTO reservation FROM credit_reservation
        WHERE (application_id, tenant_id, run_id) =
              (candidate.application_id, candidate.tenant_id, candidate.run_id) FOR NO KEY UPDATE;
        IF NOT reservation.ledger_projection AND reservation.status = 'pending' AND reservation.review_at <= statement_timestamp() THEN
            PERFORM settle_credit_reservation(reservation, 'unresolved',
                reservation.max_charge, reservation.observed_overshoot);
        END IF;
    END LOOP;
END;
$$;

-- Preserve the one-argument call made by workers already deployed.
CREATE OR REPLACE FUNCTION expire_credit_reviews(batch_size integer) RETURNS void LANGUAGE sql AS $$
    SELECT expire_credit_reviews(batch_size,NULL,ARRAY['legacy-v1','harness-v2','harness-v3'])
$$;
