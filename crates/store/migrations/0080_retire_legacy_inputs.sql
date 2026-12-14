LOCK TABLE run_approval, run_mcp_input IN SHARE ROW EXCLUSIVE MODE;

WITH affected AS (
    SELECT DISTINCT r.application_id, r.id,
        r.step_mutation_pending OR r.gateway_write_in_flight IS NOT NULL OR r.box_mutation_in_flight IS NOT NULL
        OR EXISTS (SELECT FROM gateway_operation o WHERE (o.application_id,o.run_id)=(r.application_id,r.id)
                   AND o.effect='write' AND o.state IN ('sent','task_pending')) AS uncertain
    FROM run r
    WHERE r.status IN ('queued','running','waiting_mcp_task') AND (
        EXISTS (SELECT FROM run_approval a
                WHERE (a.application_id, a.run_id) = (r.application_id, r.id)
                  AND (a.decision IS NULL OR EXISTS (
                      SELECT FROM gateway_operation o
                      WHERE (o.application_id, o.run_id, o.approval_id) = (a.application_id, a.run_id, a.id)
                        AND o.state IN ('pending', 'sent', 'task_pending')
                  )))
        OR EXISTS (SELECT FROM run_mcp_input i WHERE (i.application_id,i.run_id)=(r.application_id,r.id)
                   AND i.used_at IS NULL)
    )
), stopped AS (
    UPDATE run r SET
        status = CASE WHEN a.uncertain THEN 'needs_attention' ELSE 'failed' END::run_status,
        attention = CASE WHEN a.uncertain THEN 'recovery_unsupported' END,
        attention_at = CASE WHEN a.uncertain THEN now() END,
        failure_code = CASE WHEN NOT a.uncertain THEN 'interrupted' END,
        failure_message = CASE WHEN NOT a.uncertain THEN 'Run interrupted by retirement of legacy inputs.' END,
        finished_at = CASE WHEN NOT a.uncertain THEN now() END,
        lease_owner=NULL, lease_expires_at=NULL, updated_at=now(),
        gateway_fenced_token=NULL, gateway_token_digest=NULL, gateway_claim_binding=NULL,
        durable_fence=CASE WHEN durable_fence IS NOT NULL THEN fence+1 END,
        fence=fence+1, last_event_seq=last_event_seq+1
    FROM affected a WHERE (r.application_id,r.id)=(a.application_id,a.id)
    RETURNING r.application_id,r.id,r.last_event_seq,r.failure_code,r.failure_message,a.uncertain
), ended AS (
    UPDATE attempt SET ended_at=now() FROM stopped WHERE run_id=stopped.id AND ended_at IS NULL
), released AS (
    DELETE FROM provider_run_permit p USING stopped s WHERE (p.application_id,p.run_id)=(s.application_id,s.id)
), dequeued AS (
    DELETE FROM outbox USING stopped WHERE run_id=stopped.id
)
INSERT INTO run_event (application_id,run_id,seq,type,payload)
SELECT application_id,id,last_event_seq,
       CASE WHEN uncertain THEN 'status.changed' ELSE 'run.failed' END,
       CASE WHEN uncertain THEN '{"status":"needs_attention"}'::jsonb
            ELSE jsonb_build_object('failure',jsonb_build_object('code',failure_code,'message',failure_message)) END
FROM stopped;

DELETE FROM run_mcp_input;
DELETE FROM run_approval;
