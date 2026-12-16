ALTER TABLE application ADD CONSTRAINT root_limits CHECK (
    root_credit_limit > 0 AND root_service_limit > 0 AND root_execution_limit_us > 0
    AND root_wall_limit_us > 0 AND root_human_wait_limit_us >= 0 AND root_max_depth >= 0
    AND root_max_parallel > 0
) NOT VALID;

ALTER TABLE run
    ADD CONSTRAINT run_node_policy CHECK (
        (execution_policy_version = 'root-ledger-v1') = (execution_node_id IS NOT NULL)
        AND (execution_node_id IS NULL OR execution_root_id IS NOT NULL)) NOT VALID,
    ADD CONSTRAINT run_node_link FOREIGN KEY (application_id,execution_root_id,execution_node_id)
        REFERENCES execution_node NOT VALID;
ALTER TABLE workflow
    ADD CONSTRAINT workflow_node_policy CHECK (
        (execution_policy_version = 'root-ledger-v1') = (execution_node_id IS NOT NULL)
        AND (execution_node_id IS NULL OR execution_root_id IS NOT NULL)) NOT VALID,
    ADD CONSTRAINT workflow_node_link FOREIGN KEY (application_id,execution_root_id,execution_node_id)
        REFERENCES execution_node NOT VALID;
ALTER TABLE team_job
    ADD CONSTRAINT team_job_node_pair CHECK (
        (execution_root_id IS NULL) = (execution_node_id IS NULL)
        AND execution_root_id = id AND execution_node_id = id) NOT VALID,
    ADD CONSTRAINT team_job_node_link FOREIGN KEY (application_id,execution_root_id,execution_node_id)
        REFERENCES execution_node NOT VALID;
ALTER TABLE workflow_call
    ADD CONSTRAINT workflow_call_node_pair CHECK ((execution_root_id IS NULL) = (execution_node_id IS NULL)) NOT VALID,
    ADD CONSTRAINT workflow_call_node_link FOREIGN KEY (application_id,execution_root_id,execution_node_id)
        REFERENCES execution_node NOT VALID;
ALTER TABLE operator_model_call
    ADD CONSTRAINT operator_call_policy CHECK (
        (execution_policy_version = 'root-ledger-v1') = (execution_node_id IS NOT NULL)
        AND (execution_node_id IS NULL) = (execution_charge_id IS NULL)
        AND (execution_node_id IS NULL OR execution_root_id IS NOT NULL)) NOT VALID,
    ADD CONSTRAINT operator_node_link FOREIGN KEY (application_id,execution_root_id,execution_node_id)
        REFERENCES execution_node NOT VALID,
    ADD CONSTRAINT operator_charge_link FOREIGN KEY (application_id,execution_root_id,execution_charge_id)
        REFERENCES execution_charge NOT VALID;
ALTER TABLE credit_reservation ADD CONSTRAINT projection_per_call
    CHECK (NOT ledger_projection OR per_call_accounting) NOT VALID;

-- A scoped FK alone would let two nodes in one root swap their backing records.
CREATE FUNCTION check_ledger_backing() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_TABLE_NAME='workflow' THEN
        IF EXISTS (SELECT FROM execution_node n JOIN execution_root e
                     ON (e.application_id,e.id)=(n.application_id,n.root_id)
                   WHERE (n.application_id,n.root_id,n.id,n.workflow_id)=
                         (NEW.application_id,NEW.execution_root_id,NEW.execution_node_id,NEW.id)
                     AND (e.tenant_id,e.actor_id)=(NEW.tenant_id,NEW.actor_id)) THEN
            RETURN NEW;
        END IF;
    ELSIF TG_TABLE_NAME='team_job' THEN
        IF EXISTS (SELECT FROM execution_root e JOIN team t
                     ON (t.application_id,t.tenant_id,t.actor_id)=(e.application_id,e.tenant_id,e.actor_id)
                   WHERE (e.application_id,e.id,t.id)=(NEW.application_id,NEW.execution_root_id,NEW.team_id)
                     AND e.kind='team_job') THEN
            RETURN NEW;
        END IF;
    ELSIF TG_TABLE_NAME='workflow_call' THEN
        IF EXISTS (SELECT FROM run r WHERE (r.application_id,r.id,r.execution_root_id)=
                   (NEW.application_id,NEW.parent_run_id,NEW.execution_root_id)
                   AND r.execution_node_id IS NOT NULL) THEN
            RETURN NEW;
        END IF;
    ELSIF TG_TABLE_NAME='operator_model_call' THEN
        IF EXISTS (SELECT FROM execution_charge c JOIN execution_root e
                     ON (e.application_id,e.id)=(c.application_id,c.root_id)
                   JOIN execution_node n ON (n.application_id,n.root_id,n.id,n.run_id)=
                                             (c.application_id,c.root_id,c.node_id,c.run_id)
                   WHERE (c.application_id,c.root_id,c.node_id,c.id,c.operator_call_id,c.run_id,c.attempt_id,e.tenant_id)=
                         (NEW.application_id,NEW.execution_root_id,NEW.execution_node_id,NEW.execution_charge_id,
                          NEW.id,NEW.run_id,NEW.attempt_id,NEW.tenant_id)) THEN
            RETURN NEW;
        END IF;
    END IF;
    RAISE EXCEPTION 'mismatched execution backing' USING ERRCODE = 'foreign_key_violation';
END;
$$;
CREATE TRIGGER check_workflow_backing AFTER INSERT OR UPDATE OF execution_node_id,tenant_id,actor_id ON workflow
    FOR EACH ROW WHEN (NEW.execution_node_id IS NOT NULL) EXECUTE FUNCTION check_ledger_backing();
CREATE TRIGGER check_team_backing AFTER INSERT OR UPDATE OF execution_root_id,execution_node_id,team_id ON team_job
    FOR EACH ROW WHEN (NEW.execution_node_id IS NOT NULL) EXECUTE FUNCTION check_ledger_backing();
CREATE TRIGGER check_workflow_call_backing AFTER INSERT OR UPDATE OF execution_root_id,execution_node_id,parent_run_id
    ON workflow_call FOR EACH ROW WHEN (NEW.execution_node_id IS NOT NULL) EXECUTE FUNCTION check_ledger_backing();
CREATE TRIGGER check_operator_backing BEFORE INSERT OR UPDATE OF execution_root_id,execution_node_id,execution_charge_id,run_id,attempt_id,tenant_id
    ON operator_model_call FOR EACH ROW WHEN (NEW.execution_node_id IS NOT NULL) EXECUTE FUNCTION check_ledger_backing();

-- The deferred funding check only runs at insertion. Keep its binding stable.
CREATE FUNCTION protect_run_node() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'immutable execution node binding' USING ERRCODE = 'check_violation';
END;
$$;
CREATE TRIGGER protect_run_node BEFORE UPDATE OF execution_node_id,session_id ON run
    FOR EACH ROW WHEN (OLD.execution_node_id IS NOT NULL AND
       (NEW.execution_node_id,NEW.session_id) IS DISTINCT FROM (OLD.execution_node_id,OLD.session_id))
    EXECUTE FUNCTION protect_run_node();

-- A ledger projection cannot generate a second reserve, transfer or refund.
CREATE FUNCTION reject_projection_entry() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF EXISTS (SELECT FROM credit_reservation c WHERE c.ledger_projection
               AND (c.application_id,c.tenant_id,c.run_id)=(NEW.application_id,NEW.tenant_id,NEW.run_id)) THEN
        RAISE EXCEPTION 'ledger projection has no legacy entries' USING ERRCODE = 'check_violation';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER reject_projection_entry BEFORE INSERT ON credit_entry FOR EACH ROW EXECUTE FUNCTION reject_projection_entry();

CREATE OR REPLACE FUNCTION require_run_credit_hold() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF NEW.execution_policy_version='root-ledger-v1' THEN
        IF NOT EXISTS (
            SELECT FROM execution_root e JOIN execution_node n ON (n.application_id,n.root_id)=(e.application_id,e.id)
            JOIN execution_allocation a ON (a.application_id,a.root_id,a.node_id)=(n.application_id,n.root_id,n.id)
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

CREATE OR REPLACE FUNCTION bind_attempt_credit_hold() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    UPDATE credit_reservation credit
    SET attempt_id = NEW.id, status = 'executing', revision = credit.revision + 1
    FROM run r
    WHERE (credit.application_id, credit.run_id) = (r.application_id, r.id)
      AND NOT credit.ledger_projection AND r.execution_node_id IS NULL
      AND r.id = NEW.run_id AND credit.status = 'reserved'
      AND ((r.status = 'running' AND r.fence = NEW.fence)
           OR (r.status = 'queued' AND r.fence + 1 = NEW.fence));
    RETURN NULL;
END;
$$;

CREATE OR REPLACE FUNCTION close_transitioned_run_credit_holds() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
DECLARE
    targets jsonb;
BEGIN
    SELECT jsonb_agg(jsonb_build_object('application_id', current_run.application_id, 'run_id', current_run.id))
    INTO targets
    FROM old_runs previous JOIN new_runs current_run USING (application_id, id)
    WHERE current_run.execution_node_id IS NULL AND previous.status IS DISTINCT FROM current_run.status
      AND current_run.status IN ('succeeded', 'failed', 'cancelled', 'needs_attention');
    IF targets IS NOT NULL THEN
        PERFORM close_credit_reservations(targets);
    END IF;
    RETURN NULL;
END;
$$;

-- Narrow the existing trigger predicates. Keep the legacy function bodies and
-- their order. Projections will be written by the ledger settlement path.
CREATE OR REPLACE TRIGGER settle_terminal_model_call_credit AFTER UPDATE OF status ON run
FOR EACH ROW WHEN (NEW.execution_node_id IS NULL AND (NEW.status IN ('succeeded', 'failed', 'cancelled', 'needs_attention') AND OLD.status IS DISTINCT FROM NEW.status))
EXECUTE FUNCTION settle_terminal_model_call_credit();

CREATE OR REPLACE TRIGGER settle_unstarted_workflow_attempt AFTER UPDATE OF status ON run
FOR EACH ROW WHEN (NEW.execution_node_id IS NULL AND (NEW.workflow_id IS NOT NULL AND NEW.status IN ('succeeded', 'failed', 'cancelled', 'needs_attention')))
EXECUTE FUNCTION settle_unstarted_workflow_attempt();

CREATE OR REPLACE TRIGGER release_abandoned_delegation AFTER UPDATE OF status, fence ON run
FOR EACH ROW WHEN (NEW.execution_node_id IS NULL AND (OLD.status = 'running' AND (NEW.status <> 'running' OR NEW.fence <> OLD.fence)))
EXECUTE FUNCTION release_abandoned_delegation();

CREATE OR REPLACE TRIGGER settle_unstarted_team_turn AFTER UPDATE OF status ON run FOR EACH ROW
WHEN (NEW.execution_node_id IS NULL AND (NEW.workflow_id IS NULL AND NEW.status IN ('succeeded','failed','cancelled','needs_attention')))
EXECUTE FUNCTION settle_unstarted_team_turn();

CREATE OR REPLACE TRIGGER close_workflow_credit AFTER UPDATE OF status ON workflow FOR EACH ROW
WHEN (NEW.execution_node_id IS NULL AND (OLD.status = 'running' AND NEW.status <> 'running')) EXECUTE FUNCTION close_workflow_credit();

CREATE OR REPLACE TRIGGER close_team_credit AFTER UPDATE OF closed ON team_job FOR EACH ROW
WHEN (NEW.execution_node_id IS NULL AND (NEW.closed AND NOT OLD.closed)) EXECUTE FUNCTION close_workflow_credit();

CREATE OR REPLACE TRIGGER settle_finished_model_call_credit
AFTER UPDATE OF finished_at, input_tokens, output_tokens ON operator_model_call FOR EACH ROW
WHEN (NEW.execution_charge_id IS NULL AND (NEW.finished_at IS NOT NULL
      AND (OLD.finished_at IS NULL OR OLD.input_tokens IS NULL OR OLD.output_tokens IS NULL)))
EXECUTE FUNCTION settle_finished_model_call_credit();

CREATE OR REPLACE TRIGGER refund_delegation_call AFTER UPDATE OF committed ON model_call_credit FOR EACH ROW
WHEN (NEW.ledger_projection IS FALSE AND (NEW.delegation_id IS NOT NULL AND NEW.committed IS DISTINCT FROM COALESCE(OLD.committed, OLD.held)))
EXECUTE FUNCTION refund_delegation_call();

CREATE OR REPLACE TRIGGER propagate_workflow_pause AFTER UPDATE OF paused_budget,status ON run
FOR EACH ROW WHEN (NEW.execution_node_id IS NULL AND (NEW.workflow_id IS NOT NULL AND
    (OLD.paused_budget IS DISTINCT FROM NEW.paused_budget OR
     (OLD.paused_budget IS NOT NULL AND NEW.status NOT IN ('running','waiting_mcp_task')))))
EXECUTE FUNCTION propagate_workflow_pause();

CREATE OR REPLACE TRIGGER team_input_pause AFTER UPDATE OF paused_budget,status ON run FOR EACH ROW
WHEN (NEW.execution_node_id IS NULL AND (OLD.paused_budget IS DISTINCT FROM NEW.paused_budget OR
      (OLD.paused_budget IS NOT NULL AND NEW.status NOT IN ('running','waiting_mcp_task'))))
EXECUTE FUNCTION team_input_pause();

CREATE OR REPLACE TRIGGER accumulate_run_input_wait BEFORE UPDATE OF paused_budget ON run
FOR EACH ROW WHEN (NEW.execution_node_id IS NULL AND ((OLD.paused_budget IS NULL) <> (NEW.paused_budget IS NULL)))
EXECUTE FUNCTION accumulate_input_wait();

-- 0105 settles all finished calls of a terminal run, even when called from
-- maintenance for just one stranded hold. Filter each hold inside that loop.
CREATE OR REPLACE FUNCTION settle_run_model_call_credit(app uuid, target uuid, only_call uuid DEFAULT NULL)
RETURNS void LANGUAGE plpgsql AS $$
DECLARE
    terminal boolean;
    call record;
    charge numeric;
    actual bigint;
    released bigint;
    overshoot numeric;
    changed boolean := false;
    available bigint;
    previous bigint;
    root workflow_credit_reservation;
    slice_left bigint;
BEGIN
    -- Take the run lock before reading either side of the transition. The run
    -- trigger reads operator calls without locking them, so a concurrent call
    -- update can wait here without blocking the terminal transaction.
    SELECT r.status IN ('succeeded', 'failed', 'cancelled', 'needs_attention') INTO terminal
    FROM run r WHERE (r.application_id, r.id) = (app, target) FOR NO KEY UPDATE;
    terminal := COALESCE(terminal, true);

    FOR call IN
        SELECT h.*, c.input_tokens IS NOT NULL AND c.output_tokens IS NOT NULL AS measured,
               COALESCE(c.input_tokens, c.recovery_estimated_input_tokens) AS input,
               COALESCE(c.output_tokens, c.recovery_estimated_output_tokens, 0) AS output,
               c.web_search_cost_usd, a.input_token_rate, a.output_token_rate, r.workflow_credit_id
        FROM model_call_credit h
        JOIN operator_model_call c ON (c.application_id, c.id) = (h.application_id, h.call_id)
        JOIN credit_allocation a ON (a.application_id, a.tenant_id, a.revision) =
                                    (h.application_id, h.tenant_id, h.allocation_revision)
        LEFT JOIN credit_reservation r ON (r.application_id, r.run_id) = (h.application_id, h.run_id)
        WHERE (h.application_id, h.run_id) = (app, target)
          AND NOT h.ledger_projection AND c.execution_charge_id IS NULL
          AND c.execution_policy_version IN ('legacy-v1','harness-v2','harness-v3')
          AND (only_call IS NULL OR h.call_id = only_call) AND c.finished_at IS NOT NULL
          AND (h.committed IS NULL OR h.estimated)
          AND ((terminal AND h.committed IS NULL) OR
               (c.input_tokens IS NOT NULL AND c.output_tokens IS NOT NULL))
        ORDER BY h.tenant_id, h.period_start, h.call_id
    LOOP
        charge := call.input::numeric * call.input_token_rate + call.output::numeric * call.output_token_rate
                  + ceiling(COALESCE(call.web_search_cost_usd, 0) * call.search_credits_per_usd);
        IF NOT call.measured THEN
            charge := CASE WHEN call.workflow_credit_id IS NOT NULL THEN call.held
                ELSE least(call.held, greatest(1, COALESCE(charge, call.held))) END;
        END IF;
        previous := COALESCE(call.committed, call.held);
        released := CASE WHEN call.committed IS NULL THEN call.held ELSE 0 END;
        SELECT b.ceiling - b.committed - b.held INTO available FROM credit_budget b
        WHERE (b.application_id, b.tenant_id, b.period_start) = (app, call.tenant_id, call.period_start)
        FOR NO KEY UPDATE;
        IF call.workflow_credit_id IS NOT NULL THEN
            SELECT * INTO root FROM workflow_credit_reservation
            WHERE (application_id, workflow_id, tenant_id) = (app, call.workflow_credit_id, call.tenant_id)
            FOR NO KEY UPDATE;
            available := CASE WHEN NOT root.closed THEN root.remaining
                              ELSE least(available, coalesce(root.remaining, 0)) END;
        END IF;
        -- A delegated call never draws more than its slice has left; once the
        -- slice is released, a late correction cannot raise the charge.
        slice_left := NULL;
        IF call.delegation_id IS NOT NULL THEN
            SELECT remaining INTO slice_left FROM delegation_credit
            WHERE (application_id, run_id, delegation_id) = (app, target, call.delegation_id)
            FOR NO KEY UPDATE;
            available := COALESCE(slice_left, 0);
        END IF;
        actual := least(charge, previous + available)::bigint;
        IF slice_left IS NOT NULL THEN
            -- The tenant already holds the whole slice. Move the measured
            -- amount straight from held to committed, leaving the enclosing
            -- workflow untouched, even when its free balance is zero.
            released := released + actual - previous;
        ELSIF call.workflow_credit_id IS NOT NULL THEN
            UPDATE workflow_credit_reservation SET remaining = remaining + previous - actual
            WHERE (application_id, workflow_id) = (app, call.workflow_credit_id);
            IF NOT root.closed THEN released := released + actual - previous; END IF;
        END IF;
        UPDATE credit_budget b
        SET held = b.held - released, committed = b.committed + actual - COALESCE(call.committed, 0)
        WHERE (b.application_id, b.tenant_id, b.period_start) = (app, call.tenant_id, call.period_start);
        overshoot := greatest(charge - call.held, 0);
        UPDATE model_call_credit h
        SET committed = actual, estimated = NOT call.measured, observed_overshoot = overshoot
        WHERE (h.application_id, h.call_id) = (app, call.call_id);
        changed := changed OR call.committed IS DISTINCT FROM actual OR call.observed_overshoot <> overshoot;
    END LOOP;
    IF changed THEN
        UPDATE credit_reservation r SET revision = r.revision + 1
        WHERE (r.application_id, r.run_id) = (app, target);
    END IF;
END;
$$;
