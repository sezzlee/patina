-- Compare each whole stage at its original position, even across amendments.
-- The split child supplies the alias, the immutable authority supplies the exact
-- catalog key and the child session independently records the admitted identity.
SELECT a.step_id, child.agent_identity AS admitted,
       jsonb_build_object('name',c.agent_name,'purpose','','id',pin.catalog_entry_id,
                          'version',pin.catalog_version) AS catalog,
       v.definition_digest AS catalog_digest,
       coalesce(jsonb_array_length(agent.body #> '{tools,workflows}'),0)>0 AS nested_workflows,
       pin.definition_digest IS DISTINCT FROM (child.agent_identity->>'digest') AS inconsistent
FROM execution_plan_revision final
CROSS JOIN LATERAL jsonb_array_elements(final.definition->'stages') WITH ORDINALITY d(stage,pos)
JOIN execution_plan_stage s ON (s.application_id,s.root_id,s.plan_id,s.stage_id)=($1,$2,$3,stage->>'id')
JOIN execution_plan_revision frozen ON (frozen.application_id,frozen.root_id,frozen.plan_id,frozen.revision)=
    ($1,$2,$3,s.revision) AND frozen.definition->'stages'->(pos::int-1)=stage
JOIN execution_split g ON (g.application_id,g.root_id,g.id,g.parent_run_id)=($1,$2,s.group_id,$5)
JOIN execution_plan_attempt a ON (a.application_id,a.root_id,a.plan_id,a.group_id)=($1,$2,$3,s.group_id)
JOIN execution_plan_step t ON (t.application_id,t.root_id,t.plan_id,t.step_id,t.started_revision)=
    ($1,$2,$3,a.step_id,s.revision)
JOIN execution_split_child c ON (c.application_id,c.root_id,c.group_id,c.ordinal)=($1,$2,a.group_id,a.ordinal)
JOIN run r ON (r.application_id,r.execution_root_id,r.execution_parent_run_id,r.execution_node_id,r.id)=
    ($1,$2,$5,c.child_node_id,c.child_node_id)
JOIN session child ON (child.application_id,child.id,child.split_owner_node_id)=($1,r.session_id,$5)
JOIN execution_authority pin ON (pin.application_id,pin.root_id,pin.node_id)=($1,$2,c.child_node_id)
LEFT JOIN catalog_entry e ON (e.application_id,e.id)=($1,pin.catalog_entry_id::uuid)
    AND e.kind='agent' AND e.archived_at IS NULL
LEFT JOIN catalog_version v ON (v.application_id,v.entry_id,v.version)=($1,e.id,pin.catalog_version)
LEFT JOIN catalog_definition agent ON (agent.application_id,agent.kind,agent.digest)=($1,'agent',v.definition_digest)
WHERE (final.application_id,final.root_id,final.plan_id,final.revision)=($1,$2,$3,$4)
  AND s.revision <= $4 AND t.kind='task' AND NOT t.retired AND r.status='succeeded'
  AND stage->'tasks'->a.ordinal::int->>'id'=a.step_id
  AND pin.subject_kind='agent' AND pin.catalog_entry_id IS NOT NULL AND pin.catalog_version IS NOT NULL
ORDER BY r.id
