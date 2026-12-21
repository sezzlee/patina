-- Like questions, plan summaries cross split edges only. A workflow step
-- and a team member each have their own visible stream within a shared root.
CREATE FUNCTION emit_plan_event(p execution_plan, event_name text, details jsonb,
                                owner_seq integer DEFAULT NULL) RETURNS void LANGUAGE plpgsql AS $$
DECLARE
    visible uuid := question_owner(p.application_id,p.owner_run_id);
    seq_no integer := owner_seq;
    flow uuid;
    ended boolean;
    writer xid;
    body jsonb := jsonb_build_object('planId',p.id,'ownerNodeId',p.owner_node_id,
                                    'revision',p.active_revision) || details;
BEGIN
    IF seq_no IS NULL THEN
        UPDATE run SET last_event_seq=last_event_seq+1,updated_at=clock_timestamp()
          WHERE (application_id,execution_root_id,id)=(p.application_id,p.root_id,visible)
          RETURNING last_event_seq,workflow_id,finished_at IS NOT NULL,xmin
          INTO STRICT seq_no,flow,ended,writer;
        -- A batch can finish the visible owner and several children at once.
        -- Move only the unpublished terminal of this transaction. The run
        -- update and a batched terminal insert share an xid even in a savepoint.
        IF ended THEN
            UPDATE run_event SET seq=seq_no
              WHERE (application_id,run_id,seq)=(p.application_id,visible,seq_no-1)
                AND type IN ('run.succeeded','run.failed','run.cancelled')
                AND xmin IN (writer,pg_current_xact_id()::xid);
            IF FOUND THEN seq_no := seq_no-1; END IF;
        END IF;
    ELSE
        SELECT workflow_id INTO STRICT flow FROM run
          WHERE (application_id,execution_root_id,id)=(p.application_id,p.root_id,visible);
    END IF;
    INSERT INTO run_event(application_id,run_id,seq,type,payload)
        VALUES(p.application_id,visible,seq_no,event_name,body);
    IF flow IS NOT NULL THEN
        WITH advanced AS (
            UPDATE workflow w SET last_event_seq=w.last_event_seq+1,updated_at=clock_timestamp()
            FROM workflow_invocation i
            WHERE (w.application_id,w.id)=(p.application_id,flow) AND w.rust_owned
              AND (i.application_id,i.workflow_id,i.run_id)=(p.application_id,flow,visible)
              AND i.status='running'
            RETURNING w.last_event_seq,w.updated_at,i.path
        )
        INSERT INTO workflow_event(application_id,workflow_id,seq,type,payload,created_at)
        SELECT p.application_id,flow,last_event_seq,event_name,
               body || jsonb_build_object('path',path,'runId',visible),updated_at FROM advanced;
    END IF;
END;
$$;

CREATE FUNCTION emit_plan_revision() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    p execution_plan;
    delta jsonb;
BEGIN
    SELECT * INTO STRICT p FROM execution_plan
        WHERE (application_id,root_id,id)=(NEW.application_id,NEW.root_id,NEW.plan_id);
    IF NEW.base_revision=0 THEN
        PERFORM emit_plan_event(p,'plan.created','{}');
    ELSE
        -- Compare positions as well as content, excluding the admitted prefix
        -- from both reservation counts. Only stable IDs leave this function.
        WITH tasks AS (
            SELECT v.revision,s.stage->>'id' AS stage_id,s.pos AS stage_pos,t.pos,t.task,
                   t.task->>'id' AS step_id
            FROM execution_plan_revision v
            CROSS JOIN LATERAL jsonb_array_elements(v.definition->'stages') WITH ORDINALITY s(stage,pos)
            CROSS JOIN LATERAL jsonb_array_elements(s.stage->'tasks') WITH ORDINALITY t(task,pos)
            WHERE (v.application_id,v.root_id,v.plan_id)=(p.application_id,p.root_id,p.id)
              AND v.revision IN (NEW.base_revision,NEW.revision)
              AND NOT EXISTS (SELECT FROM execution_plan_stage a
                  WHERE (a.application_id,a.root_id,a.plan_id,a.stage_id)=
                        (p.application_id,p.root_id,p.id,s.stage->>'id'))
        ), diff AS (
            SELECT step_id FROM tasks GROUP BY step_id
            HAVING count(*)=1 OR count(DISTINCT (stage_id,stage_pos,pos,task))>1
        )
        SELECT jsonb_build_object('previousRevision',NEW.base_revision,
            'affectedStepIds',ARRAY(SELECT step_id FROM diff ORDER BY step_id),
            'reservedBefore',count(*) FILTER (WHERE revision=NEW.base_revision),
            'reservedAfter',count(*) FILTER (WHERE revision=NEW.revision))
        INTO delta FROM tasks;
        PERFORM emit_plan_event(p,'plan.amended',delta);
    END IF;
    RETURN NULL;
END;
$$;
CREATE TRIGGER emit_plan_revision AFTER INSERT ON execution_plan_revision
    FOR EACH ROW EXECUTE FUNCTION emit_plan_revision();

CREATE FUNCTION emit_plan_stage() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    p execution_plan;
    steps text[];
BEGIN
    SELECT * INTO STRICT p FROM execution_plan
        WHERE (application_id,root_id,id)=(NEW.application_id,NEW.root_id,NEW.plan_id);
    SELECT array_agg(task->>'id' ORDER BY pos) INTO steps FROM execution_plan_revision v
        CROSS JOIN LATERAL jsonb_array_elements(v.definition->'stages') s(stage)
        CROSS JOIN LATERAL jsonb_array_elements(stage->'tasks') WITH ORDINALITY t(task,pos)
        WHERE (v.application_id,v.root_id,v.plan_id,v.revision)=(p.application_id,p.root_id,p.id,NEW.revision)
          AND stage->>'id'=NEW.stage_id;
    PERFORM emit_plan_event(p,'plan.stage.started',jsonb_build_object(
        'stageId',NEW.stage_id,'groupId',NEW.group_id,'stepIds',steps));
    RETURN NULL;
END;
$$;
CREATE TRIGGER emit_plan_stage AFTER INSERT ON execution_plan_stage
    FOR EACH ROW EXECUTE FUNCTION emit_plan_stage();

CREATE FUNCTION emit_plan_attempt() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    p execution_plan;
    owning_plan uuid;
    step text;
    source_id uuid;
BEGIN
    SELECT a.step_id,a.plan_id INTO step,owning_plan
    FROM execution_split_child c JOIN execution_plan_attempt a
      ON (a.application_id,a.root_id,a.group_id,a.ordinal)=(c.application_id,c.root_id,c.group_id,c.ordinal)
    WHERE (c.application_id,c.root_id,c.child_node_id)=(NEW.application_id,NEW.execution_root_id,NEW.id);
    IF NOT FOUND THEN RETURN NULL; END IF;
    SELECT * INTO STRICT p FROM execution_plan
        WHERE (application_id,root_id,id)=(NEW.application_id,NEW.execution_root_id,owning_plan);
    IF NEW.status='needs_attention' THEN
        SELECT operation_id INTO source_id FROM plan_write_sources(p.application_id,p.root_id,p.id)
            WHERE step_id=step AND disposition='uncertain' ORDER BY operation_id LIMIT 1;
        PERFORM emit_plan_event(p,'plan.needs_attention',jsonb_build_object('stepId',step,'operationId',source_id));
    ELSE
        PERFORM emit_plan_event(p,'plan.step.completed',jsonb_build_object(
            'stepId',step,'outcome',NEW.status,'failureCode',NEW.failure_code));
    END IF;
    RETURN NULL;
END;
$$;
CREATE TRIGGER emit_plan_attempt AFTER UPDATE OF status ON run
    FOR EACH ROW WHEN (NEW.execution_parent_run_id IS NOT NULL AND OLD.status<>NEW.status
        AND NEW.status IN ('succeeded','failed','cancelled','needs_attention'))
    EXECUTE FUNCTION emit_plan_attempt();

-- A cancellation or a parked final answer can close a plan before
-- the owner ends. Remember the notification without consulting run_event.
ALTER TABLE execution_plan ADD COLUMN early_outcome_emitted boolean NOT NULL DEFAULT false;

CREATE FUNCTION emit_early_plan_outcome() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    cause text;
    event_name text;
BEGIN
    IF EXISTS (SELECT FROM run WHERE (application_id,id)=(NEW.application_id,NEW.owner_run_id)
               AND status IN ('succeeded','failed','cancelled','needs_attention')) THEN
        RETURN NEW;
    END IF;
    IF EXISTS (SELECT FROM execution_root WHERE (application_id,id)=(NEW.application_id,NEW.root_id)
               AND state<>'open') THEN
        cause := 'execution_stopped';
    ELSIF EXISTS (
        WITH RECURSIVE path AS (
            SELECT parent_id,cancel_requested_at FROM execution_node
            WHERE (application_id,root_id,id)=(NEW.application_id,NEW.root_id,NEW.owner_node_id)
            UNION ALL
            SELECT n.parent_id,n.cancel_requested_at FROM path a JOIN execution_node n
              ON (n.application_id,n.root_id,n.id)=(NEW.application_id,NEW.root_id,a.parent_id)
        ) SELECT FROM path WHERE cancel_requested_at IS NOT NULL
    ) THEN
        cause := 'branch_cancelled';
    END IF;
    IF cause IS NOT NULL THEN
        event_name := 'plan.cancelled';
    ELSIF EXISTS (SELECT FROM execution_plan_step t
        WHERE (t.application_id,t.root_id,t.plan_id)=(NEW.application_id,NEW.root_id,NEW.id)
          AND t.kind='task' AND NOT t.retired AND t.started_revision IS NULL) THEN
        event_name := 'plan.abandoned';
        cause := 'unstarted_stages';
    ELSE
        RETURN NEW;
    END IF;
    NEW.early_outcome_emitted := true;
    PERFORM emit_plan_event(NEW,event_name,jsonb_build_object('reason',cause));
    RETURN NEW;
END;
$$;
CREATE TRIGGER emit_early_plan_outcome BEFORE UPDATE OF state ON execution_plan
    FOR EACH ROW WHEN (OLD.state='open' AND NEW.state='closed')
    EXECUTE FUNCTION emit_early_plan_outcome();

-- Owners can close while children drain. Only the final answer establishes
-- success. Reserve a sequence before the terminal event in the same UPDATE
-- so the stream cannot terminate before the plan outcome.
-- The BEFORE trigger only changes its own tuple. All cross-run writes
-- wait until the outer UPDATE has finished visiting its target rows.
CREATE FUNCTION reserve_plan_outcome() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF EXISTS (SELECT FROM execution_plan
               WHERE (application_id,root_id,owner_run_id)=(NEW.application_id,NEW.execution_root_id,NEW.id)
                 AND NOT early_outcome_emitted)
       AND question_owner(NEW.application_id,NEW.id)=NEW.id THEN
        NEW.last_event_seq := NEW.last_event_seq+1;
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER reserve_plan_outcome BEFORE UPDATE OF status ON run
    FOR EACH ROW WHEN (NEW.execution_root_id IS NOT NULL AND OLD.status<>NEW.status
        AND NEW.status IN ('succeeded','failed','cancelled'))
    EXECUTE FUNCTION reserve_plan_outcome();

CREATE FUNCTION emit_plan_outcome() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    p execution_plan;
    event_name text;
    details jsonb;
    seq_no integer;
BEGIN
    SELECT * INTO p FROM execution_plan
        WHERE (application_id,root_id,owner_run_id)=(NEW.application_id,NEW.execution_root_id,NEW.id);
    IF NOT FOUND OR p.early_outcome_emitted THEN RETURN NEW; END IF;
    IF NEW.status='cancelled' THEN
        event_name := 'plan.cancelled';
        details := jsonb_build_object('reason','owner_cancelled');
    ELSIF NEW.status='failed' THEN
        event_name := 'plan.abandoned';
        details := jsonb_build_object('reason','owner_failed');
    ELSIF EXISTS (SELECT FROM execution_plan_step t
        WHERE (t.application_id,t.root_id,t.plan_id)=(p.application_id,p.root_id,p.id)
          AND t.kind='task' AND NOT t.retired AND t.started_revision IS NULL) THEN
        event_name := 'plan.abandoned';
        details := jsonb_build_object('reason','unstarted_stages');
    ELSIF EXISTS (
        SELECT FROM execution_plan_attempt a JOIN execution_split_child c
          ON (c.application_id,c.root_id,c.group_id,c.ordinal)=(a.application_id,a.root_id,a.group_id,a.ordinal)
        JOIN run r ON (r.application_id,r.execution_root_id,r.id)=(a.application_id,a.root_id,c.child_node_id)
        WHERE (a.application_id,a.root_id,a.plan_id)=(p.application_id,p.root_id,p.id) AND r.status<>'succeeded'
    ) OR EXISTS (SELECT FROM plan_write_sources(p.application_id,p.root_id,p.id) WHERE disposition='uncertain') THEN
        event_name := 'plan.abandoned';
        details := jsonb_build_object('reason','incomplete_tasks');
    ELSE
        event_name := 'plan.completed';
        details := jsonb_build_object('lastSuccessfulRevision',p.active_revision);
    END IF;
    IF question_owner(p.application_id,p.owner_run_id)=NEW.id THEN
        seq_no := OLD.last_event_seq+1;
    END IF;
    PERFORM emit_plan_event(p,event_name,details,seq_no);
    RETURN NEW;
END;
$$;
CREATE TRIGGER emit_plan_outcome AFTER UPDATE OF status ON run
    FOR EACH ROW WHEN (NEW.execution_root_id IS NOT NULL AND OLD.status<>NEW.status
        AND NEW.status IN ('succeeded','failed','cancelled'))
    EXECUTE FUNCTION emit_plan_outcome();
