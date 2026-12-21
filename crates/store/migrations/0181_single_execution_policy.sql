-- Serialize the cutover with admissions, including transactions started by
-- the previous API. Closed records retain their original provenance.
LOCK TABLE application, execution_root, workflow, run IN SHARE ROW EXCLUSIVE MODE;

DO $$
BEGIN
    IF EXISTS (SELECT FROM run t
               WHERE t.status NOT IN ('succeeded','failed','cancelled')
                 AND (t.execution_policy_version IS DISTINCT FROM 'root-ledger-v2'
                      OR NOT EXISTS (SELECT FROM execution_root e
                         WHERE (e.application_id,e.id)=(t.application_id,t.execution_root_id)
                           AND e.ledger_format=2 AND e.policy_version='root-ledger-v2'))) THEN
        RAISE EXCEPTION '0181 blocked by unfinished runs on an old execution policy. Finish or cancel them and resolve any needs_attention runs before retrying.';
    END IF;
    IF EXISTS (SELECT FROM workflow t
               WHERE t.status NOT IN ('succeeded','failed','cancelled')
                 AND (t.execution_policy_version IS DISTINCT FROM 'root-ledger-v2'
                      OR NOT EXISTS (SELECT FROM execution_root e
                         WHERE (e.application_id,e.id)=(t.application_id,t.execution_root_id)
                           AND e.ledger_format=2 AND e.policy_version='root-ledger-v2'))) THEN
        RAISE EXCEPTION '0181 blocked by unfinished workflows on an old execution policy. Finish or cancel them before retrying.';
    END IF;
    IF EXISTS (SELECT FROM execution_root
               WHERE state <> 'closed'
                 AND (ledger_format <> 2 OR policy_version <> 'root-ledger-v2')) THEN
        RAISE EXCEPTION '0181 blocked by unclosed execution roots on an old policy or ledger format. Drain and close them with the previous worker before retrying.';
    END IF;
END;
$$;

UPDATE application SET execution_policy_version='root-ledger-v2'
WHERE execution_policy_version IS DISTINCT FROM 'root-ledger-v2';

-- The previous API checks that this trigger is enabled and calls the
-- readiness function with both names even for format 2 admissions.
CREATE OR REPLACE FUNCTION require_ledger_worker() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.expires_at > statement_timestamp() AND NOT worker_supports_policy(NEW.adapters,'root-ledger-v2') THEN
        RAISE EXCEPTION 'incompatible execution policy capabilities' USING ERRCODE='check_violation';
    END IF;
    RETURN NEW;
END;
$$;

CREATE OR REPLACE FUNCTION execution_policy_fleet_ready(policy text) RETURNS boolean
LANGUAGE sql STABLE AS $$
    SELECT policy IN ('root-ledger-v1','root-ledger-v2') AND coordination_fleet_ready()
$$;
