-- Drops the credit columns that the previous release neither reads nor writes. Four of them
-- (execution_root.reserved_credit, credit_blocked and credit_overshoot, and
-- execution_charge.measured_credit) may hold amounts recorded before spend was measured in
-- USD. Those amounts are discarded; tokens and USD are kept in operator_model_call.
-- The other columns were never filled by a current release, so a value in them stops the
-- migration.
DO $$
BEGIN
    IF EXISTS (SELECT FROM execution_root WHERE period_start IS NOT NULL OR allocation_revision IS NOT NULL)
        OR EXISTS (SELECT FROM execution_charge WHERE search_credits_per_usd IS NOT NULL)
        OR EXISTS (SELECT FROM run_metrics WHERE credits IS NOT NULL) THEN
        RAISE EXCEPTION 'credit columns still hold recorded values'
            USING HINT = 'Export the values you need, clear them and run the migration again.';
    END IF;
END $$;

CREATE OR REPLACE FUNCTION protect_execution_root() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF (NEW.application_id,NEW.id,NEW.tenant_id,NEW.actor_id,NEW.kind,NEW.policy_version,
        NEW.experiment_variant_id,NEW.policy_digest,NEW.funding_kind,
        NEW.admitted_at,NEW.wall_deadline_at,NEW.execution_limit_us,
        NEW.human_wait_limit_us,NEW.max_depth,NEW.max_parallel)
       IS DISTINCT FROM
       (OLD.application_id,OLD.id,OLD.tenant_id,OLD.actor_id,OLD.kind,OLD.policy_version,
        OLD.experiment_variant_id,OLD.policy_digest,OLD.funding_kind,
        OLD.admitted_at,OLD.wall_deadline_at,OLD.execution_limit_us,
        OLD.human_wait_limit_us,OLD.max_depth,OLD.max_parallel) THEN
        RAISE EXCEPTION 'immutable execution root' USING ERRCODE = 'check_violation';
    END IF;
    NEW.revision := OLD.revision + 1;
    RETURN NEW;
END;
$$;

CREATE OR REPLACE FUNCTION check_execution_allocation() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    item execution_allocation;
    parent uuid;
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
    PERFORM 1 FROM execution_root
      WHERE (application_id,id)=(item.application_id,item.root_id) FOR NO KEY UPDATE;
    SELECT parent_id INTO parent FROM execution_node
      WHERE (application_id,root_id,id)=(item.application_id,item.root_id,item.node_id);
    IF parent IS NOT NULL THEN
        PERFORM check_allocation_children(item.application_id,item.root_id,parent,item.dimension);
    END IF;
    PERFORM check_allocation_children(item.application_id,item.root_id,item.node_id,item.dimension);
    RETURN NULL;
END;
$$;

DROP INDEX execution_root_period;
ALTER TABLE execution_root
    DROP CONSTRAINT execution_root_check5,
    DROP CONSTRAINT legacy_funding,
    DROP CONSTRAINT shared_budget_bounds,
    DROP COLUMN period_start,
    DROP COLUMN allocation_revision,
    DROP COLUMN reserved_credit,
    DROP COLUMN credit_blocked,
    DROP COLUMN credit_overshoot,
    ADD CONSTRAINT legacy_funding CHECK (ledger_format=2 OR funding_kind IS NOT NULL) NOT VALID;

ALTER TABLE execution_charge
    DROP CONSTRAINT provider_charge_bounds,
    DROP CONSTRAINT measured_credit_bounds,
    DROP COLUMN search_credits_per_usd,
    DROP COLUMN measured_credit,
    ADD CONSTRAINT dispatch_fence_bounds CHECK (dispatch_fence >= 0) NOT VALID,
    ADD CONSTRAINT overshoot_paid_bounds CHECK (overshoot_paid BETWEEN 0 AND observed_overshoot) NOT VALID;

ALTER TABLE workflow DROP COLUMN requires_credit_root;
ALTER TABLE run_metrics DROP COLUMN credits;
