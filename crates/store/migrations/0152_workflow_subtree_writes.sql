CREATE FUNCTION run_subtree_has_write(app uuid, root uuid, attempt_run uuid,
    harvesting boolean DEFAULT false, invalid_tool_output boolean DEFAULT false)
RETURNS boolean LANGUAGE sql STABLE AS $$
    WITH RECURSIVE subtree(node_id,run_id) AS (
        -- Legacy attempts have no node. Inline delegates share their owner's run.
        SELECT (SELECT n.id FROM execution_node n
                WHERE (n.application_id,n.root_id,n.run_id)=(app,root,attempt_run)
                  AND n.delegation_id IS NULL), attempt_run
        UNION ALL
        SELECT n.id,n.run_id FROM subtree s JOIN execution_node n
          ON (n.application_id,n.root_id,n.parent_id)=(app,root,s.node_id)
    )
    SELECT EXISTS (
        SELECT FROM subtree s JOIN gateway_operation o
          ON (o.application_id,o.run_id)=(app,s.run_id)
        WHERE o.effect='write'
          -- Only the active run's own check includes pending and pre-0140 operations.
          AND ((o.execution_root_id=root AND o.state<>'pending')
               OR (harvesting AND o.run_id=attempt_run
                   AND (o.execution_root_id=root OR o.execution_root_id IS NULL)))
          AND NOT (invalid_tool_output AND o.run_id=attempt_run AND o.state='succeeded')
          AND NOT (o.state='failed' AND EXISTS (
              SELECT FROM run_input i
              WHERE (i.application_id,i.run_id,i.id)=(app,o.run_id,o.input_id)
                AND i.resolution IN ('decline','expired','revoked')))
    )
$$;

CREATE OR REPLACE FUNCTION workflow_step_has_write(app uuid, root uuid, flow uuid, step_ordinal integer, through_attempt integer)
RETURNS boolean LANGUAGE sql STABLE AS $$
    SELECT EXISTS (
        SELECT FROM run r
        WHERE (r.application_id,r.execution_root_id)=(app,root)
          AND (r.workflow_id,r.workflow_step_ordinal)=(flow,step_ordinal)
          AND r.workflow_step_attempt <= through_attempt
          AND run_subtree_has_write(app,root,r.id)
    )
$$;
