-- No defaults are selected for applications and no existing job is converted.
ALTER TABLE application
    ADD COLUMN root_credit_limit bigint,
    ADD COLUMN root_service_limit bigint,
    ADD COLUMN root_execution_limit_us bigint,
    ADD COLUMN root_wall_limit_us bigint,
    ADD COLUMN root_human_wait_limit_us bigint,
    ADD COLUMN root_max_depth integer,
    ADD COLUMN root_max_parallel integer;

CREATE TABLE execution_root (
    application_id uuid NOT NULL REFERENCES application(id),
    id uuid NOT NULL,
    tenant_id text NOT NULL,
    actor_id text NOT NULL,
    kind text NOT NULL CHECK (kind IN ('run','workflow','team_job')),
    policy_version text NOT NULL CHECK (policy_version = 'root-ledger-v1'),
    experiment_variant_id text,
    policy_digest bytea NOT NULL,
    state text NOT NULL DEFAULT 'open' CHECK (state IN ('open','cancelling','draining','needs_attention','closed')),
    funding_kind text NOT NULL CHECK (funding_kind IN ('tenant','service')),
    period_start date,
    allocation_revision bigint,
    reserved_credit bigint NOT NULL CHECK (reserved_credit > 0),
    admitted_at timestamptz NOT NULL DEFAULT clock_timestamp() CHECK (isfinite(admitted_at)),
    wall_deadline_at timestamptz NOT NULL CHECK (isfinite(wall_deadline_at) AND wall_deadline_at > admitted_at),
    execution_limit_us bigint NOT NULL CHECK (execution_limit_us > 0),
    execution_used_us bigint NOT NULL DEFAULT 0 CHECK (execution_used_us >= 0),
    running_since timestamptz CHECK (running_since >= admitted_at AND isfinite(running_since)),
    human_wait_limit_us bigint CHECK (human_wait_limit_us >= 0),
    human_wait_used_us bigint NOT NULL DEFAULT 0 CHECK (human_wait_used_us >= 0),
    human_since timestamptz CHECK (human_since >= admitted_at AND isfinite(human_since)),
    max_depth integer NOT NULL CHECK (max_depth >= 0),
    max_parallel integer NOT NULL CHECK (max_parallel > 0),
    cancel_requested_at timestamptz CHECK (cancel_requested_at >= admitted_at AND isfinite(cancel_requested_at)),
    stop_reason text,
    closed_at timestamptz CHECK (closed_at >= admitted_at AND closed_at >= coalesce(cancel_requested_at,admitted_at) AND isfinite(closed_at)),
    revision bigint NOT NULL DEFAULT 1 CHECK (revision > 0),
    PRIMARY KEY (application_id,id),
    FOREIGN KEY (application_id,tenant_id,period_start) REFERENCES credit_budget,
    FOREIGN KEY (application_id,tenant_id,allocation_revision) REFERENCES credit_allocation,
    CHECK ((funding_kind = 'tenant') = (period_start IS NOT NULL)
       AND (funding_kind = 'tenant') = (allocation_revision IS NOT NULL)),
    CHECK (running_since IS NULL OR human_since IS NULL),
    CHECK ((state = 'closed') = (closed_at IS NOT NULL)),
    CHECK (state <> 'closed' OR (running_since IS NULL AND human_since IS NULL))
);
CREATE INDEX execution_root_owner ON execution_root(application_id,tenant_id,actor_id,id);
CREATE INDEX execution_root_wall ON execution_root(wall_deadline_at,application_id,id) WHERE state <> 'closed';
CREATE INDEX execution_root_period ON execution_root(application_id,tenant_id,period_start) WHERE state <> 'closed';
CREATE INDEX execution_root_pending ON execution_root(application_id,id)
    WHERE state IN ('cancelling','draining','needs_attention') OR (cancel_requested_at IS NOT NULL AND state <> 'closed');

CREATE FUNCTION protect_execution_root() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF (NEW.application_id,NEW.id,NEW.tenant_id,NEW.actor_id,NEW.kind,NEW.policy_version,
        NEW.experiment_variant_id,NEW.policy_digest,NEW.funding_kind,NEW.period_start,NEW.allocation_revision,
        NEW.reserved_credit,NEW.admitted_at,NEW.wall_deadline_at,NEW.execution_limit_us,
        NEW.human_wait_limit_us,NEW.max_depth,NEW.max_parallel)
       IS DISTINCT FROM
       (OLD.application_id,OLD.id,OLD.tenant_id,OLD.actor_id,OLD.kind,OLD.policy_version,
        OLD.experiment_variant_id,OLD.policy_digest,OLD.funding_kind,OLD.period_start,OLD.allocation_revision,
        OLD.reserved_credit,OLD.admitted_at,OLD.wall_deadline_at,OLD.execution_limit_us,
        OLD.human_wait_limit_us,OLD.max_depth,OLD.max_parallel) THEN
        RAISE EXCEPTION 'immutable execution root' USING ERRCODE = 'check_violation';
    END IF;
    NEW.revision := OLD.revision + 1;
    RETURN NEW;
END;
$$;
CREATE TRIGGER protect_execution_root BEFORE UPDATE ON execution_root FOR EACH ROW EXECUTE FUNCTION protect_execution_root();

-- Operational records may be purged first. Links point from them to the ledger.
CREATE TABLE execution_node (
    application_id uuid NOT NULL,
    root_id uuid NOT NULL,
    id uuid NOT NULL DEFAULT uuidv7(),
    parent_id uuid,
    kind text NOT NULL,
    depth integer NOT NULL CHECK (depth >= 0),
    admission_key text NOT NULL,
    request_digest bytea NOT NULL,
    run_id uuid,
    workflow_id uuid,
    delegation_id uuid,
    logical_work_id uuid,
    attempt_number integer CHECK (attempt_number > 0),
    max_attempts integer CHECK (max_attempts > 0),
    state text NOT NULL,
    wait_kind text,
    wait_generation uuid,
    retry_at timestamptz,
    execution_limit_us bigint CHECK (execution_limit_us > 0),
    execution_start_offset_us bigint CHECK (execution_start_offset_us >= 0),
    wall_deadline_at timestamptz CHECK (isfinite(wall_deadline_at)),
    depth_ceiling integer NOT NULL CHECK (depth_ceiling >= depth),
    parallel_ceiling integer NOT NULL CHECK (parallel_ceiling > 0),
    authority_digest bytea NOT NULL,
    slot_state text CHECK (slot_state IN ('preparing','running')),
    slot_fence bigint CHECK (slot_fence >= 0),
    slot_expires_at timestamptz,
    cancel_requested_at timestamptz,
    completed_at timestamptz,
    released_at timestamptz,
    PRIMARY KEY (application_id,root_id,id),
    FOREIGN KEY (application_id,root_id) REFERENCES execution_root,
    FOREIGN KEY (application_id,root_id,parent_id) REFERENCES execution_node,
    UNIQUE (application_id,root_id,parent_id,admission_key),
    UNIQUE (application_id,root_id,logical_work_id,attempt_number),
    CHECK ((parent_id IS NULL AND id = root_id AND depth = 0)
        OR (parent_id IS NOT NULL AND id <> root_id AND parent_id <> id AND depth > 0)),
    CHECK (delegation_id IS NULL OR (run_id IS NOT NULL AND parent_id IS NOT NULL)),
    CHECK ((attempt_number IS NULL) = (logical_work_id IS NULL)
        AND (attempt_number IS NULL OR (max_attempts IS NOT NULL AND attempt_number <= max_attempts))),
    CHECK ((slot_state IS NULL) = (slot_fence IS NULL) AND (slot_state IS NULL) = (slot_expires_at IS NULL)),
    CHECK (released_at >= completed_at)
);
-- The parent check gives at most one root node. Require its presence at commit.
ALTER TABLE execution_root ADD CONSTRAINT execution_root_node FOREIGN KEY (application_id,id,id)
    REFERENCES execution_node(application_id,root_id,id) DEFERRABLE INITIALLY DEFERRED;
CREATE UNIQUE INDEX execution_node_run ON execution_node(application_id,run_id)
    WHERE run_id IS NOT NULL AND delegation_id IS NULL;
CREATE UNIQUE INDEX execution_node_delegate ON execution_node(application_id,run_id,delegation_id)
    WHERE delegation_id IS NOT NULL;
CREATE INDEX execution_node_open ON execution_node(application_id,root_id,id) WHERE completed_at IS NULL;
CREATE INDEX execution_node_due ON execution_node(retry_at,application_id,root_id,id) WHERE retry_at IS NOT NULL;

CREATE FUNCTION check_execution_node() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    root execution_root;
    parent execution_node;
BEGIN
    IF TG_OP = 'UPDATE' THEN
        IF (NEW.application_id,NEW.root_id,NEW.id,NEW.parent_id,NEW.kind,NEW.depth,NEW.admission_key,
            NEW.request_digest,NEW.run_id,NEW.workflow_id,NEW.delegation_id,NEW.logical_work_id,
            NEW.attempt_number,NEW.max_attempts,NEW.depth_ceiling,NEW.parallel_ceiling,NEW.authority_digest,
            NEW.wall_deadline_at,NEW.execution_limit_us)
           IS DISTINCT FROM
           (OLD.application_id,OLD.root_id,OLD.id,OLD.parent_id,OLD.kind,OLD.depth,OLD.admission_key,
            OLD.request_digest,OLD.run_id,OLD.workflow_id,OLD.delegation_id,OLD.logical_work_id,
            OLD.attempt_number,OLD.max_attempts,OLD.depth_ceiling,OLD.parallel_ceiling,OLD.authority_digest,
            OLD.wall_deadline_at,OLD.execution_limit_us) THEN
            RAISE EXCEPTION 'immutable execution node' USING ERRCODE = 'check_violation';
        END IF;
        RETURN NEW;
    END IF;
    SELECT * INTO root FROM execution_root
        WHERE (application_id,id)=(NEW.application_id,NEW.root_id) FOR NO KEY UPDATE;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'missing execution root' USING ERRCODE = 'foreign_key_violation';
    END IF;
    IF NEW.parent_id IS NOT NULL THEN
        SELECT * INTO parent FROM execution_node
            WHERE (application_id,root_id,id)=(NEW.application_id,NEW.root_id,NEW.parent_id);
        IF NOT FOUND THEN
            RAISE EXCEPTION 'missing execution parent' USING ERRCODE = 'foreign_key_violation';
        END IF;
    END IF;
    IF NEW.depth <> coalesce(parent.depth + 1,0)
       OR NEW.depth_ceiling > coalesce(parent.depth_ceiling,root.max_depth)
       OR NEW.parallel_ceiling > coalesce(parent.parallel_ceiling,root.max_parallel)
       OR NEW.wall_deadline_at > coalesce(parent.wall_deadline_at,root.wall_deadline_at)
       OR NEW.execution_limit_us > coalesce(parent.execution_limit_us,root.execution_limit_us) THEN
        RAISE EXCEPTION 'invalid inherited execution limits' USING ERRCODE = 'check_violation';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER check_execution_node BEFORE INSERT OR UPDATE ON execution_node FOR EACH ROW EXECUTE FUNCTION check_execution_node();

CREATE DOMAIN execution_dimension AS text CHECK (VALUE IN (
    'credit','model_attempts','model_turns','workflow_calls','invocations','invocation_attempts',
    'tasks','messages','descendants','amendments'
));
CREATE TABLE execution_allocation (
    application_id uuid NOT NULL,
    root_id uuid NOT NULL,
    node_id uuid NOT NULL,
    dimension execution_dimension NOT NULL,
    mode text NOT NULL DEFAULT 'finite' CHECK (mode IN ('finite','unmetered')),
    ceiling bigint CHECK (ceiling >= 0),
    granted bigint NOT NULL DEFAULT 0 CHECK (granted >= 0),
    returned bigint NOT NULL DEFAULT 0 CHECK (returned >= 0),
    free bigint NOT NULL DEFAULT 0 CHECK (free >= 0),
    allocated_below bigint NOT NULL DEFAULT 0 CHECK (allocated_below >= 0),
    pending bigint NOT NULL DEFAULT 0 CHECK (pending >= 0),
    consumed bigint NOT NULL DEFAULT 0 CHECK (consumed >= 0),
    revision bigint NOT NULL DEFAULT 1 CHECK (revision > 0),
    PRIMARY KEY (application_id,root_id,node_id,dimension),
    FOREIGN KEY (application_id,root_id,node_id) REFERENCES execution_node,
    CHECK ((mode = 'finite') = (ceiling IS NOT NULL)),
    CHECK (dimension <> 'credit' OR mode = 'finite'),
    CHECK (mode <> 'finite' OR (granted <= ceiling AND
           granted = returned::numeric + free + allocated_below + pending + consumed))
);

-- Check the final sibling balances, not an intermediate half of a transfer.
-- Only immediate children contribute. Their counters already include descendants.
CREATE FUNCTION check_allocation_children(app uuid, root uuid, parent uuid, resource execution_dimension)
RETURNS void LANGUAGE plpgsql AS $$
DECLARE
    budget execution_allocation;
    children record;
BEGIN
    SELECT * INTO budget FROM execution_allocation
      WHERE (application_id,root_id,node_id,dimension)=(app,root,parent,resource);
    SELECT count(*) AS n, bool_or(a.mode='unmetered') AS unmetered, max(a.ceiling) AS largest_ceiling,
           sum(a.free::numeric + a.allocated_below) AS unused,
           sum(a.pending) AS pending, sum(a.consumed) AS consumed
      INTO children FROM execution_node n JOIN execution_allocation a
        ON (a.application_id,a.root_id,a.node_id)=(n.application_id,n.root_id,n.id)
      WHERE (n.application_id,n.root_id,n.parent_id,a.dimension)=(app,root,parent,resource);
    IF children.n > 0 AND (budget.node_id IS NULL OR (budget.mode='finite' AND (
        children.unmetered OR children.largest_ceiling > budget.ceiling
        OR children.unused > budget.allocated_below
        OR children.pending > budget.pending OR children.consumed > budget.consumed))) THEN
        RAISE EXCEPTION 'allocation exceeds parent' USING ERRCODE = 'check_violation';
    END IF;
END;
$$;

CREATE FUNCTION check_execution_allocation() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    item execution_allocation;
    parent uuid;
    reserved bigint;
BEGIN
    item := coalesce(NEW,OLD);
    IF TG_OP='UPDATE' AND (NEW.application_id,NEW.root_id,NEW.node_id,NEW.dimension,NEW.mode,NEW.ceiling)
        IS DISTINCT FROM (OLD.application_id,OLD.root_id,OLD.node_id,OLD.dimension,OLD.mode,OLD.ceiling) THEN
        RAISE EXCEPTION 'immutable allocation identity' USING ERRCODE = 'check_violation';
    END IF;
    SELECT reserved_credit INTO reserved FROM execution_root
      WHERE (application_id,id)=(item.application_id,item.root_id) FOR NO KEY UPDATE;
    IF item.node_id=item.root_id AND item.dimension='credit' AND item.ceiling > reserved THEN
        RAISE EXCEPTION 'allocation exceeds root reservation' USING ERRCODE = 'check_violation';
    END IF;
    SELECT parent_id INTO parent FROM execution_node
      WHERE (application_id,root_id,id)=(item.application_id,item.root_id,item.node_id);
    IF parent IS NOT NULL THEN
        PERFORM check_allocation_children(item.application_id,item.root_id,parent,item.dimension);
    END IF;
    PERFORM check_allocation_children(item.application_id,item.root_id,item.node_id,item.dimension);
    RETURN NULL;
END;
$$;
CREATE CONSTRAINT TRIGGER check_execution_allocation AFTER INSERT OR UPDATE OR DELETE ON execution_allocation
    DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION check_execution_allocation();

CREATE TABLE execution_charge (
    application_id uuid NOT NULL,
    root_id uuid NOT NULL,
    id uuid NOT NULL DEFAULT uuidv7(),
    node_id uuid NOT NULL,
    kind text NOT NULL,
    operation_key text NOT NULL,
    request_digest bytea NOT NULL,
    decision_id uuid,
    provider_attempt_number bigint CHECK (provider_attempt_number > 0),
    run_id uuid,
    attempt_id uuid,
    fence integer CHECK (fence >= 0),
    operator_call_id uuid,
    purpose text,
    state text NOT NULL CHECK (state IN ('authorized','dispatched','measured','estimated','void')),
    estimated boolean NOT NULL DEFAULT false,
    observed_overshoot numeric(50,0) NOT NULL DEFAULT 0 CHECK (observed_overshoot >= 0),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    dispatched_at timestamptz CHECK (dispatched_at >= created_at),
    settled_at timestamptz CHECK (settled_at >= coalesce(dispatched_at,created_at)),
    revision bigint NOT NULL DEFAULT 1 CHECK (revision > 0),
    PRIMARY KEY (application_id,root_id,id),
    FOREIGN KEY (application_id,root_id) REFERENCES execution_root,
    FOREIGN KEY (application_id,root_id,node_id) REFERENCES execution_node,
    UNIQUE (application_id,root_id,node_id,kind,operation_key),
    UNIQUE (application_id,operator_call_id),
    UNIQUE (application_id,root_id,node_id,decision_id,provider_attempt_number),
    CHECK ((decision_id IS NULL) = (provider_attempt_number IS NULL)
       AND (decision_id IS NULL) = (operator_call_id IS NULL)),
    CHECK (operator_call_id IS NULL OR (run_id IS NOT NULL AND attempt_id IS NOT NULL AND fence IS NOT NULL))
);
CREATE INDEX execution_charge_pending ON execution_charge(created_at,application_id,root_id,id)
    WHERE state IN ('authorized','dispatched');
CREATE INDEX execution_charge_run ON execution_charge(application_id,run_id,id);

CREATE TABLE execution_charge_amount (
    application_id uuid NOT NULL,
    root_id uuid NOT NULL,
    charge_id uuid NOT NULL,
    dimension execution_dimension NOT NULL,
    reserved bigint NOT NULL CHECK (reserved >= 0),
    settled bigint CHECK (settled BETWEEN 0 AND reserved),
    PRIMARY KEY (application_id,root_id,charge_id,dimension),
    FOREIGN KEY (application_id,root_id,charge_id) REFERENCES execution_charge
);

ALTER TABLE run ADD COLUMN execution_node_id uuid;
ALTER TABLE workflow ADD COLUMN execution_node_id uuid;
ALTER TABLE workflow_call ADD COLUMN execution_root_id uuid, ADD COLUMN execution_node_id uuid;
ALTER TABLE operator_model_call ADD COLUMN execution_node_id uuid, ADD COLUMN execution_charge_id uuid;
