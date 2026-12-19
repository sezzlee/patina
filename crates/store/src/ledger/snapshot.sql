SELECT CASE WHEN e.ledger_format=2 AND $6::int IS NULL AND e.state='open' THEN
          CASE WHEN e.credit_blocked THEN to_jsonb('credit'::text)
               WHEN (a.free=0 OR t.free=0) AND EXISTS (SELECT FROM run x WHERE
                 (x.application_id,x.execution_root_id)=(e.application_id,e.id) AND x.status='waiting_mcp_task'
                 AND x.limit_wait->>'reason'='model_calls' AND x.cancel_requested_at IS NULL)
               THEN to_jsonb('model_calls'::text) END END AS root_limit,
       e.revision,n.estimated_context_remaining AS context_left,a.mode AS attempt_mode,t.mode AS turn_mode,e.admitted_at,coalesce(n.completed_at,e.closed_at) AS ended,
       coalesce(e.stop_reason,CASE WHEN e.credit_blocked THEN 'credit' END,CASE WHEN r.failure_code='resource_exhausted' THEN r.failure_reason END) AS reason,
       e.funding_kind,c.granted,c.consumed+e.credit_overshoot AS consumed,c.pending,c.returned,
       CASE WHEN e.ledger_format=2 AND $6::int IS NULL THEN e.credit_overshoot END AS outstanding_overshoot,
       CASE WHEN e.credit_blocked THEN 0 ELSE greatest(c.free-e.credit_overshoot,0) END AS free,c.allocated_below,
       CASE WHEN e.credit_blocked THEN 0 ELSE greatest(l.free-e.credit_overshoot,0) END AS local,
       e.max_parallel,
       (SELECT count(*)::int FROM execution_node x
         WHERE (x.application_id,x.root_id)=(e.application_id,e.id) AND x.slot_expires_at>clock_timestamp()) AS active,
       a.ceiling::int AS attempts,t.ceiling::int AS turns,a.free AS attempts_left,t.free AS turns_left,
       a.consumed AS attempts_spent,t.consumed AS turns_spent,
       r.max_output_tokens,CASE WHEN r.id IS NOT NULL THEN coalesce(p.credential_ref NOT LIKE 'chatgpt:%',true) END AS enforced,
       CASE WHEN r.status='queued' AND r.step_sequence=0 AND r.execution_deadline_at IS NULL
         THEN r.created_at+(p.settings->>'queueTimeoutMs')::bigint*interval '1 ms' END AS queue_expiry,
       CASE WHEN e.ledger_format=2 AND $6 IS NULL AND e.credit_blocked THEN 'credit'
            ELSE nullif(n.wait_kind,'limit_queue') END AS wait_kind
FROM execution_root e JOIN execution_node n ON (n.application_id,n.root_id)=(e.application_id,e.id)
LEFT JOIN workflow w ON (w.application_id,w.execution_root_id,w.execution_node_id,w.tenant_id,w.actor_id)=(e.application_id,e.id,n.id,e.tenant_id,e.actor_id) AND e.ledger_format=2
LEFT JOIN run r ON (r.application_id,r.id,r.execution_node_id)=(n.application_id,n.run_id,CASE WHEN e.ledger_format=2 AND n.kind='delegate' THEN n.parent_id ELSE n.id END)
LEFT JOIN session s ON (s.application_id,s.id,s.tenant_id,s.actor_id)=(r.application_id,r.session_id,e.tenant_id,e.actor_id)
LEFT JOIN profile_revision p ON (p.profile_id,p.revision)=(s.profile_id,s.profile_revision)
JOIN execution_allocation c ON (c.application_id,c.root_id,c.node_id,c.dimension)=(e.application_id,e.id,e.id,'credit')
JOIN execution_allocation l ON (l.application_id,l.root_id,l.node_id,l.dimension)=(e.application_id,e.id,CASE WHEN e.ledger_format=2 THEN e.id ELSE n.id END,'credit')
LEFT JOIN execution_allocation a ON (a.application_id,a.root_id,a.node_id,a.dimension)=(e.application_id,e.id,CASE WHEN e.ledger_format=2 THEN e.id ELSE n.id END,'model_attempts')
LEFT JOIN execution_allocation t ON (t.application_id,t.root_id,t.node_id,t.dimension)=(e.application_id,e.id,CASE WHEN e.ledger_format=2 THEN e.id ELSE n.id END,'model_turns')
WHERE (e.application_id,e.id,n.id)=($1,$2,$3) AND (n.delegation_id IS NULL OR e.ledger_format=2) AND (s.id IS NOT NULL OR w.id IS NOT NULL)
  AND ($4::text IS NULL OR (e.tenant_id,e.actor_id)=($4,$5))
  AND ($6::int IS NULL OR (r.fence=$6 AND r.status='running' AND r.lease_expires_at>clock_timestamp()
       AND r.cancel_requested_at IS NULL AND e.state='open' AND n.cancel_requested_at IS NULL))
