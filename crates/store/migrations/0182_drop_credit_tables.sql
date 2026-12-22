-- The previous release neither reads nor writes these objects. The guard stops
-- the migration instead of discarding balances an installation may still hold.
DO $$
DECLARE
    name text;
    filled boolean;
BEGIN
    FOREACH name IN ARRAY ARRAY['credit_allocation','credit_budget','credit_reservation','credit_entry',
        'credit_observation','credit_write_key','workflow_credit_reservation','delegation_credit','model_call_credit'] LOOP
        EXECUTE format('SELECT EXISTS (SELECT FROM %I)', name) INTO filled;
        IF filled THEN
            RAISE EXCEPTION 'table % still holds credit records', name
                USING HINT = 'Export the records you need, empty the table and run the migration again.';
        END IF;
    END LOOP;
END $$;

DROP TRIGGER attempt_bind_credit_hold ON attempt;
DROP TRIGGER run_close_credit_hold ON run;
DROP TRIGGER run_requires_credit_hold ON run;
DROP TRIGGER settle_terminal_model_call_credit ON run;
DROP TRIGGER settle_unstarted_workflow_attempt ON run;
DROP TRIGGER settle_unstarted_team_turn ON run;
DROP TRIGGER release_abandoned_delegation ON run;
DROP TRIGGER session_hide_accounting ON session;
DROP TRIGGER close_workflow_credit ON workflow;
DROP TRIGGER close_team_credit ON team_job;
DROP TRIGGER settle_finished_model_call_credit ON operator_model_call;

CREATE FUNCTION require_execution_node() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.execution_policy_version='root-ledger-v2' AND NOT EXISTS (
        SELECT FROM execution_root e JOIN execution_node n ON (n.application_id,n.root_id)=(e.application_id,e.id)
        JOIN session s ON (s.application_id,s.tenant_id,s.actor_id)=(e.application_id,e.tenant_id,e.actor_id)
        WHERE (e.application_id,e.id,n.id,n.run_id,s.id)=
              (NEW.application_id,NEW.execution_root_id,NEW.execution_node_id,NEW.id,NEW.session_id)
          AND n.delegation_id IS NULL
    ) THEN
        RAISE EXCEPTION 'missing execution node'
            USING ERRCODE='check_violation', CONSTRAINT='run_requires_execution_node';
    END IF;
    RETURN NULL;
END;
$$;
CREATE CONSTRAINT TRIGGER run_requires_execution_node AFTER INSERT ON run
    DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION require_execution_node();

CREATE OR REPLACE FUNCTION capture_run_settlement(app uuid, target uuid, backfill boolean DEFAULT false)
RETURNS void LANGUAGE sql AS $$
  INSERT INTO settlement_capture (application_id, kind, subject_id, tenant_id, actor_id,
    session_id, record, usage_key, seed)
  SELECT app, 'run_settlement', target, s.tenant_id, s.actor_id, s.id,
    jsonb_build_object('type', 'run_settlement', 'runId', target,
      'tenantId', s.tenant_id, 'actorId', s.actor_id, 'terminalStatus', r.status,
      'usage', u.usage, 'accountedUsage', NULL, 'accounting', NULL),
    CASE WHEN u.usage IS NOT NULL THEN jsonb_build_array(u.usage, NULL) END,
    backfill
  FROM run r
  JOIN session s ON (s.application_id, s.id) = (r.application_id, r.session_id)
  CROSS JOIN LATERAL (SELECT
    CASE WHEN r.input_tokens IS NOT NULL OR r.output_tokens IS NOT NULL OR r.usage_observation IS NOT NULL
      THEN CASE WHEN r.usage_observation IS NULL THEN '{}'::jsonb
                ELSE jsonb_build_object('observation', r.usage_observation) END
        || jsonb_build_object('inputTokens', r.input_tokens, 'outputTokens', r.output_tokens) END AS usage) u
  WHERE (r.application_id, r.id) = (app, target) AND s.deletion_requested_at IS NULL
    AND r.status IN ('succeeded', 'failed', 'cancelled', 'needs_attention')
  ON CONFLICT (application_id, kind, subject_id, transaction_id) DO UPDATE
    SET record = EXCLUDED.record, usage_key = EXCLUDED.usage_key
$$;

CREATE OR REPLACE FUNCTION seed_run_settlement(app uuid, target uuid) RETURNS void LANGUAGE plpgsql AS $$
BEGIN
  PERFORM 1 FROM session s JOIN run r ON (r.application_id, r.session_id) = (s.application_id, s.id)
  WHERE (r.application_id, r.id) = (app, target) FOR SHARE OF s;
  IF NOT FOUND THEN RETURN; END IF;
  PERFORM capture_run_settlement(app, target, true);
END;
$$;

CREATE OR REPLACE FUNCTION capture_settlement_transition() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  PERFORM capture_run_settlement(NEW.application_id, NEW.id);
  RETURN NULL;
END;
$$;

DROP FUNCTION unstarted_credit_hold(credit_reservation), settle_credit_reservation(credit_reservation,text,bigint,numeric),
    project_run_credit(credit_reservation), refundable_attempt_credit(credit_reservation),
    settlement_credit_evidence(credit_reservation), settlement_usage_key(credit_reservation),
    credit_usage_total(credit_reservation), close_credit_reservations(jsonb),
    expire_credit_reviews(integer), expire_credit_reviews(integer,uuid,text[]),
    record_credit_usage(uuid,text,uuid,uuid,bigint,text,bigint,bigint,boolean,bigint,bigint,boolean,boolean),
    settle_run_model_call_credit(uuid,uuid,uuid), credit_period_start(), credit_review_window(),
    settlement_json_date(timestamptz);

-- execution_root keeps its period and allocation columns; only their references go.
ALTER TABLE execution_root
    DROP CONSTRAINT execution_root_application_id_tenant_id_allocation_revisio_fkey,
    DROP CONSTRAINT execution_root_application_id_tenant_id_period_start_fkey;
DROP TABLE credit_allocation, credit_budget, credit_reservation, credit_entry, credit_observation,
    credit_write_key, workflow_credit_reservation, delegation_credit, model_call_credit;

DROP FUNCTION apply_credit_entry(), bind_attempt_credit_hold(), close_transitioned_run_credit_holds(),
    close_workflow_credit(), hide_deleted_session_accounting(), own_workflow_credit(), refund_delegation_call(),
    reject_projection_entry(), release_abandoned_delegation(), require_run_credit_hold(), return_delegation_credit(),
    settle_finished_model_call_credit(), settle_terminal_model_call_credit(), settle_unstarted_team_turn(),
    settle_unstarted_workflow_attempt(), transfer_workflow_credit();
