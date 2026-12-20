-- A task's logical identity survives every fence and head change. Descendants
-- can themselves own plans, so one operation may be evidence for several steps.
CREATE FUNCTION plan_write_sources(app uuid, root uuid, selected_plan uuid DEFAULT NULL)
RETURNS TABLE(plan_id uuid, step_id text, logical_work_id uuid, source_run_id uuid,
              operation_id uuid, disposition text)
LANGUAGE sql STABLE AS $$
    WITH RECURSIVE tree(plan,step,logical,node) AS (
        SELECT a.plan_id,a.step_id,t.logical_work_id,c.child_node_id
        FROM execution_plan_attempt a
        JOIN execution_plan_step t ON (t.application_id,t.root_id,t.plan_id,t.step_id)=
            (a.application_id,a.root_id,a.plan_id,a.step_id)
        JOIN execution_split_child c ON (c.application_id,c.root_id,c.group_id,c.ordinal)=
            (a.application_id,a.root_id,a.group_id,a.ordinal)
        WHERE (a.application_id,a.root_id)=(app,root)
          AND (selected_plan IS NULL OR a.plan_id=selected_plan)
        UNION ALL
        SELECT t.plan,t.step,t.logical,n.id FROM tree t JOIN execution_node n
          ON (n.application_id,n.root_id,n.parent_id)=(app,root,t.node)
    )
    SELECT t.plan,t.step,t.logical,n.run_id,o.id,
           CASE WHEN o.state='failed' AND i.resolution IN ('decline','expired','revoked') THEN 'declined'
                WHEN o.state IN ('sent','task_pending') THEN 'uncertain'
                ELSE o.state::text END
    FROM tree t JOIN execution_node n ON (n.application_id,n.root_id,n.id)=(app,root,t.node)
    JOIN gateway_operation o ON (o.application_id,o.execution_root_id,o.run_id)=(app,root,n.run_id)
    LEFT JOIN run_input i ON (i.application_id,i.run_id,i.id)=(app,n.run_id,o.input_id)
    WHERE n.delegation_id IS NULL AND o.effect='write'
$$;

-- A completed owner closes only its own plan. Cancellation also stops plans
-- below it, including below intermediate nodes that have already completed.
CREATE FUNCTION finish_node_plans() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF EXISTS (SELECT FROM execution_plan WHERE (application_id,root_id)=(NEW.application_id,NEW.root_id)
               AND state='open') THEN
        WITH RECURSIVE stopped(id) AS (
            SELECT NEW.id
            UNION ALL
            SELECT n.id FROM stopped s JOIN execution_node n
              ON (n.application_id,n.root_id,n.parent_id)=(NEW.application_id,NEW.root_id,s.id)
            WHERE NEW.cancel_requested_at IS NOT NULL
        )
        UPDATE execution_plan SET state='closed',closed_at=clock_timestamp()
        WHERE (application_id,root_id)=(NEW.application_id,NEW.root_id)
          AND state='open' AND owner_node_id IN (SELECT id FROM stopped);
    END IF;
    RETURN NULL;
END;
$$;
CREATE TRIGGER finish_node_plans AFTER UPDATE OF completed_at,cancel_requested_at ON execution_node
    FOR EACH ROW WHEN ((NEW.completed_at IS NOT NULL AND OLD.completed_at IS NULL)
        OR (NEW.cancel_requested_at IS NOT NULL AND OLD.cancel_requested_at IS NULL))
    EXECUTE FUNCTION finish_node_plans();

CREATE FUNCTION finish_root_plans() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    UPDATE execution_plan SET state='closed',closed_at=clock_timestamp()
    WHERE (application_id,root_id)=(NEW.application_id,NEW.id) AND state='open';
    RETURN NULL;
END;
$$;
CREATE TRIGGER finish_root_plans AFTER UPDATE OF state ON execution_root
    FOR EACH ROW WHEN (OLD.ledger_format=2 AND OLD.state='open' AND NEW.state<>'open')
    EXECUTE FUNCTION finish_root_plans();

-- Attention expiry ends the run, but does not settle the source operation.
CREATE OR REPLACE FUNCTION plan_blocks_retention(app uuid, root uuid) RETURNS boolean LANGUAGE sql STABLE AS $$
    SELECT EXISTS (
        SELECT FROM execution_plan p JOIN execution_root e ON (e.application_id,e.id)=(p.application_id,p.root_id)
        WHERE (p.application_id,p.root_id)=(app,root) AND (
            p.state='open' OR e.state<>'closed'
            OR EXISTS (SELECT FROM workflow_call c WHERE (c.application_id,c.execution_root_id)=(app,root)
                       AND c.state IN ('waiting','ready'))
            OR EXISTS (SELECT FROM gateway_operation o
                       WHERE (o.application_id,o.execution_root_id,o.run_id)=(app,root,p.owner_run_id)
                         AND o.effect='write' AND o.state IN ('sent','task_pending'))
            OR EXISTS (SELECT FROM plan_write_sources(app,root) WHERE disposition='uncertain'))
    )
$$;

-- Lease recovery may resume an existing attempt, but cannot make a decision
-- that would replay a write. Scope this to the owner or a planned branch.
CREATE FUNCTION plan_covers_run(app uuid, root uuid, candidate uuid)
RETURNS boolean LANGUAGE sql STABLE AS $$
    WITH RECURSIVE path(id) AS (
        SELECT candidate
        UNION ALL
        SELECT n.parent_id FROM path p JOIN execution_node n
          ON (n.application_id,n.root_id,n.id)=(app,root,p.id)
        WHERE n.parent_id IS NOT NULL
    )
    SELECT EXISTS (SELECT FROM execution_plan p
                   WHERE (p.application_id,p.root_id,p.owner_run_id)=(app,root,candidate))
        OR EXISTS (SELECT FROM path p JOIN execution_split_child c
                     ON (c.application_id,c.root_id,c.child_node_id)=(app,root,p.id)
                   JOIN execution_plan_attempt a ON (a.application_id,a.root_id,a.group_id,a.ordinal)=
                       (app,root,c.group_id,c.ordinal))
$$;
