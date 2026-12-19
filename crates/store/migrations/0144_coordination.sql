-- Format 1 includes both existing ledger policies. Only an explicit future
-- root writer can select format 2. No worker advertises it during expansion.
ALTER TABLE execution_root ADD COLUMN ledger_format smallint NOT NULL DEFAULT 1,
    DROP CONSTRAINT execution_root_policy_version_check,
    ADD CONSTRAINT execution_root_policy_version_check CHECK (
        (ledger_format=1 AND (policy_version='root-ledger-v1'
          OR (policy_version='root-ledger-v2' AND max_depth<=3 AND kind='run')))
        OR (ledger_format=2 AND policy_version='root-ledger-v2' AND max_depth<=3)
    ) NOT VALID;
CREATE TRIGGER immutable_ledger_format BEFORE UPDATE OF ledger_format ON execution_root
    FOR EACH ROW WHEN (NEW.ledger_format<>OLD.ledger_format) EXECUTE FUNCTION protect_run_node();

CREATE FUNCTION worker_supports_coordination(adapters jsonb) RETURNS boolean
LANGUAGE sql IMMUTABLE AS $$
    SELECT worker_supports_policy(adapters,'root-ledger-v2') AND coalesce(
        adapters->'patina' @> '{"executionLedgerFormats":[2],"maintenanceLedgerFormats":[2]}',false)
$$;
CREATE FUNCTION coordination_fleet_ready() RETURNS boolean LANGUAGE sql STABLE AS $$
    SELECT coalesce(bool_and(worker_supports_coordination(adapters)),false)
    FROM worker_registration WHERE expires_at > statement_timestamp()
$$;

ALTER TABLE application
    ADD COLUMN root_max_children integer NOT NULL DEFAULT 1000,
    ADD COLUMN root_max_descendants integer NOT NULL DEFAULT 1000,
    ADD COLUMN root_max_workflow_calls integer NOT NULL DEFAULT 16,
    ADD COLUMN root_max_invocations integer NOT NULL DEFAULT 1000,
    ADD COLUMN root_max_invocation_attempts integer NOT NULL DEFAULT 1000,
    ADD COLUMN root_max_tasks integer NOT NULL DEFAULT 64,
    ADD COLUMN root_max_messages integer NOT NULL DEFAULT 256,
    ADD CONSTRAINT coordination_defaults CHECK (
        least(root_max_children,root_max_descendants,root_max_workflow_calls,
              root_max_invocations,root_max_invocation_attempts,root_max_tasks,root_max_messages)>=0
    ) NOT VALID;

-- Lifetime usage has no transferable balance. Slots remain on execution_node.
CREATE TABLE execution_counter (
    application_id uuid NOT NULL,
    root_id uuid NOT NULL,
    node_id uuid NOT NULL,
    dimension text NOT NULL CHECK (dimension IN ('children','descendants','workflow_calls',
        'invocations','invocation_attempts','tasks','messages')),
    ceiling bigint NOT NULL CHECK (ceiling>=0),
    consumed bigint NOT NULL DEFAULT 0 CHECK (consumed BETWEEN 0 AND ceiling),
    PRIMARY KEY (application_id,root_id,node_id,dimension),
    FOREIGN KEY (application_id,root_id,node_id) REFERENCES execution_node
);
CREATE TRIGGER protect_counter BEFORE UPDATE ON execution_counter FOR EACH ROW
    WHEN ((NEW.application_id,NEW.root_id,NEW.node_id,NEW.dimension,NEW.ceiling)
      IS DISTINCT FROM (OLD.application_id,OLD.root_id,OLD.node_id,OLD.dimension,OLD.ceiling)
      OR NEW.consumed<OLD.consumed) EXECUTE FUNCTION protect_run_node();

ALTER TABLE execution_node ADD COLUMN admission_fence integer,
    ADD COLUMN counter_limits jsonb;
CREATE TRIGGER immutable_admission BEFORE UPDATE OF admission_fence,counter_limits ON execution_node
    FOR EACH ROW WHEN ((NEW.admission_fence,NEW.counter_limits) IS DISTINCT FROM
                       (OLD.admission_fence,OLD.counter_limits)) EXECUTE FUNCTION protect_run_node();

CREATE FUNCTION pin_execution_counters() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF EXISTS (SELECT FROM execution_root WHERE (application_id,id)=(NEW.application_id,NEW.root_id)
                AND ledger_format=2) THEN
        INSERT INTO execution_counter(application_id,root_id,node_id,dimension,ceiling)
        SELECT NEW.application_id,NEW.root_id,NEW.id,d,least(n,(NEW.counter_limits->>d)::bigint)
        FROM (
            SELECT dimension,ceiling FROM execution_counter
             WHERE (application_id,root_id,node_id)=(NEW.application_id,NEW.root_id,NEW.parent_id)
            UNION ALL
            SELECT v.* FROM application a CROSS JOIN LATERAL (VALUES
                ('children',a.root_max_children),('descendants',a.root_max_descendants),
                ('workflow_calls',a.root_max_workflow_calls),('invocations',a.root_max_invocations),
                ('invocation_attempts',a.root_max_invocation_attempts),
                ('tasks',a.root_max_tasks),('messages',a.root_max_messages)) v
            WHERE NEW.parent_id IS NULL AND a.id=NEW.application_id
        ) limits(d,n);
    END IF;
    RETURN NULL;
END;
$$;
CREATE TRIGGER pin_execution_counters AFTER INSERT ON execution_node
    FOR EACH ROW EXECUTE FUNCTION pin_execution_counters();

ALTER TABLE workflow DROP CONSTRAINT workflow_node_policy,
    ADD CONSTRAINT workflow_node_policy CHECK (
        (execution_policy_version IN ('root-ledger-v1','root-ledger-v2')) = (execution_node_id IS NOT NULL)
        AND (execution_node_id IS NULL OR execution_root_id IS NOT NULL)) NOT VALID;

-- Member identity is a session, and delegate and gateway subjects have no
-- catalog digest. Keep the generated column and the old format's guarantee.
ALTER TABLE execution_authority DROP CONSTRAINT execution_authority_format_version_check,
    ALTER COLUMN definition_digest DROP NOT NULL,
    ADD CONSTRAINT authority_format CHECK (
        (format_version=1 AND definition_digest IS NOT NULL) OR
        (format_version=2 AND (subject_kind IN ('member','delegate','gateway')
          OR (subject_kind IN ('workflow','agent') AND definition_digest IS NOT NULL)))
    ) NOT VALID;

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
           OR NOT EXISTS (SELECT FROM execution_allocation WHERE
                (application_id,root_id,node_id,dimension)=(e.application_id,e.id,e.id,'credit') AND granted>0)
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

-- Format 1 still requires a funded node. Format 2 shares only the root hold.
CREATE OR REPLACE FUNCTION require_run_credit_hold() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF NEW.execution_policy_version IN ('root-ledger-v1','root-ledger-v2') THEN
        IF NOT EXISTS (
            SELECT FROM execution_root e JOIN execution_node n ON (n.application_id,n.root_id)=(e.application_id,e.id)
            JOIN execution_allocation a ON (a.application_id,a.root_id,a.node_id)=(n.application_id,n.root_id,CASE WHEN e.ledger_format=2 THEN e.id ELSE n.id END)
            JOIN session s ON (s.application_id,s.tenant_id,s.actor_id)=(e.application_id,e.tenant_id,e.actor_id)
            WHERE (e.application_id,e.id,n.id,n.run_id,s.id)=
                  (NEW.application_id,NEW.execution_root_id,NEW.execution_node_id,NEW.id,NEW.session_id)
              AND n.delegation_id IS NULL AND a.dimension='credit' AND a.granted > 0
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
ALTER TABLE workflow_invocation ADD COLUMN logical_work_id uuid;

-- A policy-only worker must also fail the final claim if an older binary
-- selected a format 2 run without looking at its root.
CREATE OR REPLACE FUNCTION guard_execution_claim() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NOT EXISTS (
        SELECT FROM worker_registration w
        WHERE w.instance_id=NEW.lease_owner::uuid AND w.expires_at>statement_timestamp()
          AND w.adapters->'patina'->'executionPolicyVersions' ? NEW.execution_policy_version
          AND (NEW.execution_policy_version<>'root-ledger-v2' OR worker_supports_coordination(w.adapters)
               OR NOT EXISTS (SELECT FROM execution_root e WHERE (e.application_id,e.id)=
                    (NEW.application_id,NEW.execution_root_id) AND e.ledger_format=2))
    ) THEN RETURN NULL; END IF;
    RETURN NEW;
END;
$$;

-- Format 2 carries only lifetime counters below the root. An old transfer
-- must not create a second spendable balance, even inside a later transaction.
CREATE FUNCTION check_shared_funding() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF EXISTS (SELECT FROM execution_root WHERE (application_id,id)=(NEW.application_id,NEW.root_id)
               AND ledger_format=2) THEN
        RAISE EXCEPTION 'coordinated children share root funding' USING ERRCODE='check_violation';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER check_shared_funding BEFORE INSERT ON execution_allocation
    FOR EACH ROW WHEN (NEW.node_id<>NEW.root_id AND NEW.dimension='credit')
    EXECUTE FUNCTION check_shared_funding();

CREATE TRIGGER immutable_logical_work BEFORE UPDATE OF logical_work_id ON workflow_invocation
    FOR EACH ROW WHEN (OLD.logical_work_id IS NOT NULL AND
        NEW.logical_work_id IS DISTINCT FROM OLD.logical_work_id) EXECUTE FUNCTION protect_run_node();
