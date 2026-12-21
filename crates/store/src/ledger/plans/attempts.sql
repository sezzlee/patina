WITH uncertain AS MATERIALIZED (
    SELECT step_id,operation_id,source_run_id FROM plan_write_sources($1,$2,$3) WHERE disposition='uncertain'
)
SELECT jsonb_build_object(
    'stageId',s.stage_id,'stepId',a.step_id,'logicalWorkId',t.logical_work_id,
    'startedRevision',s.revision,'groupId',s.group_id,'ordinal',a.ordinal,'childNodeId',c.child_node_id,
    'status',CASE WHEN r.status='waiting_mcp_task' THEN 'waiting' ELSE r.status::text END,
    'failureCode',CASE WHEN r.status='failed' THEN r.failure_code END,
    'pendingInputIds',ARRAY(SELECT i.id FROM run_input i
        WHERE (i.application_id,i.run_id)=($1,c.child_node_id) AND i.source='agent' AND i.state='open' ORDER BY i.id),
    'uncertainOperations',ARRAY(SELECT jsonb_build_object('operationId',u.operation_id,'sourceRunId',u.source_run_id)
        FROM uncertain u WHERE u.step_id=a.step_id ORDER BY u.operation_id))
FROM execution_plan_attempt a
JOIN execution_plan_stage s ON (s.application_id,s.root_id,s.plan_id,s.group_id)=($1,$2,$3,a.group_id)
JOIN execution_plan_step t ON (t.application_id,t.root_id,t.plan_id,t.step_id)=($1,$2,$3,a.step_id)
JOIN execution_split_child c ON (c.application_id,c.root_id,c.group_id,c.ordinal)=($1,$2,a.group_id,a.ordinal)
JOIN run r ON (r.application_id,r.execution_root_id,r.id)=($1,$2,c.child_node_id)
WHERE (a.application_id,a.root_id,a.plan_id)=($1,$2,$3)
ORDER BY s.group_id,a.ordinal
