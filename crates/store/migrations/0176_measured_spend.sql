-- Old writers can still pin service rates and a reservation. A later migration
-- removes the unused credit objects after format 1 and those writers retire.
ALTER TABLE application ADD COLUMN root_max_usd double precision,
    ADD CONSTRAINT valid_root_max_usd CHECK (root_max_usd > 0 AND root_max_usd < 'Infinity') NOT VALID;
ALTER TABLE execution_root
    ALTER COLUMN reserved_credit DROP NOT NULL,
    ALTER COLUMN funding_kind DROP NOT NULL,
    ADD COLUMN max_usd numeric,
    ADD CONSTRAINT valid_max_usd CHECK (max_usd > 0 AND max_usd <= '1.7976931348623157e308'::numeric) NOT VALID,
    ADD CONSTRAINT legacy_funding CHECK (ledger_format=2 OR
        (reserved_credit IS NOT NULL AND funding_kind IS NOT NULL)) NOT VALID;
ALTER TABLE run_resume ADD COLUMN waiting_on_usd boolean NOT NULL DEFAULT false;
ALTER TABLE execution_resume ADD COLUMN waiting_on_usd boolean NOT NULL DEFAULT false;

-- Estimates cover missing usage only after a send has settled. A measured
-- cost already includes search and replaces the estimate in the same row.
CREATE FUNCTION call_spend_usd(c operator_model_call) RETURNS numeric LANGUAGE sql IMMUTABLE AS $$
    SELECT CASE WHEN c.credential_kind='api_key' AND c.finished_at IS NOT NULL THEN
        coalesce(c.cost_usd,coalesce(c.recovery_estimated_cost_usd,0)+coalesce(c.web_search_cost_usd,0))
        ELSE 0 END
$$;

CREATE FUNCTION application_spend_usd(app uuid) RETURNS numeric LANGUAGE sql STABLE AS $$
    SELECT coalesce((SELECT sum(call_spend_usd(c)) FROM operator_model_call c
        WHERE application_id=app AND credential_kind='api_key'
          AND started_at BETWEEN date_trunc('month',statement_timestamp(),'UTC') AND statement_timestamp()),0)
      + coalesce((SELECT sum(cost_usd) FROM operator_reported_usage
        WHERE application_id=app
          AND occurred_at BETWEEN date_trunc('month',statement_timestamp(),'UTC') AND statement_timestamp()),0)
$$;

CREATE FUNCTION application_budget_reached(app uuid) RETURNS boolean LANGUAGE sql STABLE AS $$
    SELECT CASE WHEN monthly_budget_usd IS NULL THEN false
        ELSE application_spend_usd(app)>=monthly_budget_usd END FROM application WHERE id=app
$$;

CREATE FUNCTION execution_spend_limit(app uuid, root uuid) RETURNS text LANGUAGE sql STABLE AS $$
    SELECT CASE
        WHEN ledger_format<>2 THEN NULL
        WHEN application_budget_reached(app) THEN 'application_budget'
        WHEN max_usd IS NOT NULL AND max_usd <= (SELECT sum(call_spend_usd(c)) FROM operator_model_call c
            WHERE (application_id,execution_root_id)=(app,root) AND execution_charge_id IS NOT NULL
              AND credential_kind='api_key') THEN 'usd'
    END FROM execution_root WHERE (application_id,id)=(app,root)
$$;

-- A pre-upgrade format-2 wait has no USD ceiling. Format 1 still owns its holds.
CREATE FUNCTION spend_wait_changed(app uuid, root uuid, reason text) RETURNS boolean LANGUAGE sql STABLE AS $$
    SELECT CASE WHEN reason IN ('application_budget','usd') THEN EXISTS (
                    SELECT FROM execution_root WHERE (application_id,id)=(app,root) AND ledger_format=2
                    AND execution_spend_limit(app,root) IS DISTINCT FROM reason)
                WHEN reason='credit' THEN EXISTS (SELECT FROM execution_root
                    WHERE (application_id,id)=(app,root) AND ledger_format=2)
                ELSE false END
$$;

CREATE FUNCTION execution_spend(app uuid, root uuid, node uuid) RETURNS jsonb LANGUAGE sql STABLE AS $$
    WITH totals AS (
        SELECT execution_node_id, credential_kind, sum(input_tokens) AS inputs,
            sum(output_tokens) AS outputs, sum(cache_read_tokens) AS reads,
            sum(cache_write_tokens) AS writes, sum(call_spend_usd(c)) AS cost,
            sum(recovery_estimated_cost_usd) FILTER (WHERE credential_kind='api_key' AND cost_usd IS NULL) AS estimate
        FROM operator_model_call c
        WHERE (application_id,execution_root_id)=(app,root) AND execution_charge_id IS NOT NULL
          AND finished_at IS NOT NULL
        GROUP BY GROUPING SETS ((credential_kind), (execution_node_id,credential_kind))
    ), usage AS (
        SELECT execution_node_id, trim_scale(coalesce(sum(cost),0)) AS usd, trim_scale(coalesce(sum(estimate),0)) AS estimated,
            jsonb_object_agg(CASE credential_kind WHEN 'api_key' THEN 'apiKey' ELSE 'subscription' END,
                jsonb_build_object('inputTokens',coalesce(inputs,0),'outputTokens',coalesce(outputs,0),
                                   'cacheReadTokens',coalesce(reads,0),'cacheWriteTokens',coalesce(writes,0))) AS tokens
        FROM totals WHERE execution_node_id IS NULL OR execution_node_id=node GROUP BY execution_node_id
    )
    SELECT jsonb_build_object(
        'root',jsonb_build_object('usd',coalesce(r.usd,0),'estimatedUsd',coalesce(r.estimated,0),'tokens',coalesce(r.tokens,'{}')),
        'node',jsonb_build_object('usd',coalesce(n.usd,0),'estimatedUsd',coalesce(n.estimated,0),'tokens',coalesce(n.tokens,'{}')),
        'maxUsd',e.max_usd,'overshootUsd',trim_scale(greatest(0,coalesce(r.usd,0)-e.max_usd)),
        'applicationBudget',CASE WHEN a.monthly_budget_usd IS NOT NULL THEN jsonb_build_object(
            'spentUsd',trim_scale(application_spend_usd(app)),'monthlyBudgetUsd',a.monthly_budget_usd) END)
    FROM execution_root e JOIN application a ON a.id=e.application_id LEFT JOIN usage r ON r.execution_node_id IS NULL
        LEFT JOIN usage n ON n.execution_node_id=node
    WHERE (e.application_id,e.id)=(app,root)
$$;

CREATE OR REPLACE FUNCTION check_execution_authority() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    e execution_root;
    a execution_authority;
    r run;
BEGIN
    SELECT * INTO STRICT e FROM execution_root WHERE (application_id,id)=(NEW.application_id,NEW.root_id);
    IF e.policy_version<>'root-ledger-v2' THEN RETURN NULL; END IF;
    SELECT * INTO a FROM execution_authority
     WHERE (application_id,root_id,node_id,authority_digest,format_version)=
           (NEW.application_id,NEW.root_id,NEW.id,NEW.authority_digest,e.ledger_format);
    IF NOT FOUND THEN
        RAISE EXCEPTION 'missing execution authority' USING ERRCODE='check_violation';
    END IF;
    IF e.ledger_format=2 THEN
        IF (NEW.parent_id IS NULL AND NEW.kind<>e.kind)
           OR (NEW.parent_id IS NOT NULL AND NEW.kind IN ('run','team_job'))
           OR (NEW.kind<>'workflow_step' AND (NEW.logical_work_id IS NOT NULL OR NEW.max_attempts IS NOT NULL))
           OR (NEW.kind NOT IN ('workflow','workflow_step') AND NEW.workflow_id IS NOT NULL)
           OR ((NEW.kind='delegate')<>(NEW.delegation_id IS NOT NULL))
           OR (NEW.parent_id IS NOT NULL AND NEW.admission_fence IS NULL)
        THEN RAISE EXCEPTION 'invalid coordinated node' USING ERRCODE='check_violation'; END IF;
        IF NEW.kind='workflow' AND a.subject_kind='workflow' AND NEW.run_id IS NULL
           AND NEW.workflow_id=NEW.id AND EXISTS (
            SELECT FROM workflow w WHERE (w.application_id,w.execution_root_id,w.execution_node_id,w.id,
                w.execution_policy_version,w.tenant_id,w.actor_id)=(e.application_id,e.id,NEW.id,NEW.id,
                e.policy_version,e.tenant_id,e.actor_id)
              AND w.execution_parent_run_id IS NOT DISTINCT FROM NEW.parent_id
              AND w.definition_identity->>'digest'=a.definition_digest)
        THEN RETURN NULL; END IF;
        IF NEW.kind='delegate' AND a.subject_kind='delegate' AND NEW.delegation_id=NEW.id
           AND NEW.run_id=NEW.parent_id AND EXISTS (
            SELECT FROM run owner WHERE (owner.application_id,owner.execution_root_id,
                owner.execution_node_id,owner.id,owner.fence)=(e.application_id,e.id,
                NEW.parent_id,NEW.run_id,NEW.admission_fence))
        THEN RETURN NULL; END IF;
    END IF;
    SELECT * INTO r FROM run WHERE (application_id,execution_root_id,execution_node_id,id,execution_policy_version)
        =(e.application_id,e.id,NEW.id,NEW.run_id,e.policy_version);
    IF FOUND THEN
        IF e.ledger_format=1 AND r.execution_parent_run_id IS NOT DISTINCT FROM NEW.parent_id
           AND a.subject_kind='agent' THEN RETURN NULL; END IF;
        IF NEW.run_id=NEW.id AND NEW.delegation_id IS NULL AND e.ledger_format=2 THEN
            IF NEW.kind='workflow_step' AND NEW.workflow_id=NEW.parent_id AND r.workflow_id=NEW.workflow_id
               AND r.workflow_step_attempt=NEW.attempt_number AND r.execution_parent_run_id IS NULL
               AND EXISTS (SELECT FROM workflow_invocation i WHERE
                  (i.application_id,i.workflow_id,i.ordinal,i.logical_work_id,i.attempts,i.run_id)=
                  (e.application_id,NEW.workflow_id,r.workflow_step_ordinal,NEW.logical_work_id,NEW.attempt_number,NEW.id))
               AND EXISTS (SELECT FROM session s WHERE (s.application_id,s.id,s.workflow_id)=
                  (e.application_id,r.session_id,NEW.workflow_id)
                  AND a.subject_kind=CASE WHEN s.gateway_target IS NULL THEN 'agent' ELSE 'gateway' END)
            THEN RETURN NULL; END IF;
            IF r.execution_parent_run_id IS NOT DISTINCT FROM NEW.parent_id AND r.workflow_id IS NULL THEN
                IF NEW.kind IN ('run','task') AND a.subject_kind='agent' THEN RETURN NULL; END IF;
                IF NEW.kind IN ('team_job','team_assignment','team_wake') AND a.subject_kind='member'
                   AND EXISTS (SELECT FROM team_job j JOIN team_member m USING(application_id,team_id)
                       JOIN team_turn t ON (t.application_id,t.root_id,t.session_id)=(j.application_id,j.id,m.session_id)
                       WHERE (j.application_id,j.execution_root_id,j.id,m.session_id,t.run_id)=
                             (e.application_id,e.id,e.id,r.session_id,r.id)
                         AND t.sender_run_id IS NOT DISTINCT FROM NEW.parent_id
                         AND (NEW.kind='team_assignment')=(t.task_key IS NOT NULL)
                         AND (j.team_id::text,m.session_id::text)=
                             (a.effective#>>'{subject,team}',a.effective#>>'{subject,session}'))
                THEN RETURN NULL; END IF;
            END IF;
        END IF;
    END IF;
    RAISE EXCEPTION 'mismatched execution backing' USING ERRCODE='check_violation';
END;
$$;

-- Keep the session and node binding for both formats. Only format 1 requires a hold.
CREATE OR REPLACE FUNCTION require_run_credit_hold() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF NEW.execution_policy_version IN ('root-ledger-v1','root-ledger-v2') THEN
        IF NOT EXISTS (
            SELECT FROM execution_root e JOIN execution_node n ON (n.application_id,n.root_id)=(e.application_id,e.id)
            JOIN session s ON (s.application_id,s.tenant_id,s.actor_id)=(e.application_id,e.tenant_id,e.actor_id)
            WHERE (e.application_id,e.id,n.id,n.run_id,s.id)=
                  (NEW.application_id,NEW.execution_root_id,NEW.execution_node_id,NEW.id,NEW.session_id)
              AND n.delegation_id IS NULL AND (e.ledger_format=2 OR EXISTS (
                SELECT FROM execution_allocation a WHERE (a.application_id,a.root_id,a.node_id,a.dimension)
                    =(n.application_id,n.root_id,n.id,'credit') AND a.granted>0))
        ) OR EXISTS (SELECT FROM credit_reservation c WHERE (c.application_id,c.run_id)=(NEW.application_id,NEW.id)
                     AND NOT c.ledger_projection) THEN
            RAISE EXCEPTION 'missing funded execution node' USING ERRCODE='check_violation', CONSTRAINT='run_requires_credit_hold';
        END IF;
        RETURN NULL;
    END IF;
    IF EXISTS (
        SELECT 1 FROM session s JOIN credit_allocation a USING (application_id, tenant_id)
        WHERE s.application_id = NEW.application_id AND s.id = NEW.session_id
          AND NOT EXISTS (
              SELECT 1 FROM credit_entry e
              WHERE (e.application_id, e.tenant_id, e.run_id) = (a.application_id, a.tenant_id, NEW.id)
                AND e.kind = 'reserve' AND e.revision = 1
          )
    ) THEN
        RAISE EXCEPTION 'An allocated workspace requires a credit hold'
            USING ERRCODE = 'check_violation', CONSTRAINT = 'run_requires_credit_hold';
    END IF;
    RETURN NULL;
END;
$$;

-- Both generations of writers can issue partial increases during rollout.
CREATE OR REPLACE TRIGGER patina_workflow_grant AFTER INSERT ON execution_resume
FOR EACH ROW WHEN (NOT NEW.waiting_on_credit AND NOT NEW.waiting_on_usd)
EXECUTE FUNCTION notify_patina_workflow();
