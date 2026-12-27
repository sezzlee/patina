SELECT CASE WHEN $6::int IS NULL AND e.state='open' THEN
          CASE WHEN gate.reason IS NOT NULL THEN to_jsonb(gate.reason)
               WHEN (a.free=0 OR t.free=0) AND EXISTS (SELECT FROM run x WHERE
                 (x.application_id,x.execution_root_id)=(e.application_id,e.id) AND x.status='waiting_mcp_task'
                 AND x.limit_wait->>'reason'='model_calls' AND x.cancel_requested_at IS NULL)
               THEN to_jsonb('model_calls'::text) END END AS root_limit,
       e.revision,n.estimated_context_remaining AS context_left,a.mode AS attempt_mode,t.mode AS turn_mode,e.admitted_at,coalesce(n.completed_at,e.closed_at) AS ended,
       coalesce(e.stop_reason,gate.reason,CASE WHEN r.failure_code='resource_exhausted' THEN r.failure_reason END) AS reason,
       execution_spend(e.application_id,e.id,n.id) AS spend,
       a.ceiling::int AS attempts,t.ceiling::int AS turns,a.free AS attempts_left,t.free AS turns_left,
       a.consumed AS attempts_spent,t.consumed AS turns_spent,
       CASE WHEN $6 IS NULL THEN
           coalesce(CASE WHEN n.id=e.id THEN a.consumed END, calls.attempts,
               CASE WHEN a.mode IS NOT NULL THEN 0 END) END AS used_attempts,
       CASE WHEN $6 IS NULL THEN
           coalesce(CASE WHEN n.id=e.id THEN t.consumed+t.pending END, calls.turns,
               CASE WHEN t.mode IS NOT NULL THEN 0 END) END AS used_turns,
       r.max_output_tokens,CASE WHEN r.id IS NOT NULL THEN coalesce(p.credential_ref NOT LIKE 'chatgpt:%',true) END AS enforced,
       CASE WHEN r.status='queued' AND r.step_sequence=0 AND r.execution_deadline_at IS NULL
         THEN r.created_at+(p.settings->>'queueTimeoutMs')::bigint*interval '1 ms' END AS queue_expiry,
       CASE WHEN $6 IS NULL AND gate.reason IS NOT NULL THEN gate.reason
            ELSE nullif(n.wait_kind,'limit_queue') END AS wait_kind
FROM execution_root e JOIN execution_node n ON (n.application_id,n.root_id)=(e.application_id,e.id)
LEFT JOIN workflow w ON (w.application_id,w.execution_root_id,w.execution_node_id,w.tenant_id,w.actor_id)=(e.application_id,e.id,n.id,e.tenant_id,e.actor_id)
LEFT JOIN run r ON (r.application_id,r.id,r.execution_node_id)=(n.application_id,n.run_id,CASE WHEN n.kind='delegate' THEN n.parent_id ELSE n.id END)
LEFT JOIN session s ON (s.application_id,s.id,s.tenant_id,s.actor_id)=(r.application_id,r.session_id,e.tenant_id,e.actor_id)
LEFT JOIN profile_revision p ON (p.profile_id,p.revision)=(s.profile_id,s.profile_revision)
CROSS JOIN LATERAL (SELECT execution_spend_limit($1,$2) AS reason) gate
LEFT JOIN execution_allocation a ON (a.application_id,a.root_id,a.node_id,a.dimension)=(e.application_id,e.id,e.id,'model_attempts')
LEFT JOIN execution_allocation t ON (t.application_id,t.root_id,t.node_id,t.dimension)=(e.application_id,e.id,e.id,'model_turns')
LEFT JOIN LATERAL (
    SELECT count(*) FILTER (WHERE c.state<>'void' OR c.dispatched_at IS NOT NULL) AS attempts,
           count(*) FILTER (WHERE c.state<>'void') AS turns
    FROM execution_charge c
    WHERE $6 IS NULL AND ($3<>$2 OR a.mode IS NULL OR t.mode IS NULL)
      AND (c.application_id,c.root_id,c.kind)=($1,$2,'model')
      AND ($3=$2 OR c.node_id=$3)
    HAVING count(*)>0
) calls ON true
WHERE (e.application_id,e.id,n.id)=($1,$2,$3) AND (s.id IS NOT NULL OR w.id IS NOT NULL)
  AND ($4::text IS NULL OR (e.tenant_id,e.actor_id)=($4,$5))
  AND ($6::int IS NULL OR (r.fence=$6 AND r.status='running' AND r.lease_expires_at>clock_timestamp()
       AND r.cancel_requested_at IS NULL AND e.state='open' AND n.cancel_requested_at IS NULL))
