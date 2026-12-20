-- A workflow step or team turn can share a ledger with other visible runs.
-- Follow only split edges, stopping at the first visible session.
CREATE FUNCTION question_owner(app uuid, asking_run uuid) RETURNS uuid LANGUAGE sql STABLE AS $$
    WITH RECURSIVE lineage(id, root_id, parent_id) AS (
        SELECT r.id, r.execution_root_id, s.split_owner_node_id
        FROM run r JOIN session s ON (s.application_id,s.id)=(r.application_id,r.session_id)
        WHERE (r.application_id,r.id)=(app,asking_run)
        UNION ALL
        SELECT p.id, l.root_id, s.split_owner_node_id
        FROM lineage l
        JOIN execution_split_child c ON (c.application_id,c.root_id,c.child_node_id)=(app,l.root_id,l.id)
        JOIN execution_node n ON (n.application_id,n.root_id,n.id,n.parent_id)=(app,l.root_id,l.id,l.parent_id)
        JOIN run p ON (p.application_id,p.execution_root_id,p.id)=(app,l.root_id,n.parent_id)
        JOIN session s ON (s.application_id,s.id)=(app,p.session_id)
    )
    SELECT id FROM lineage WHERE parent_id IS NULL
$$;

-- A null input id selects all open inputs. A specific id also finds resolved
-- rows so a retry can receive the original receipt.
CREATE FUNCTION visible_run_inputs(app uuid, owner_run uuid, wanted uuid)
RETURNS TABLE (asking_run uuid, input_id uuid, origin jsonb) LANGUAGE sql STABLE AS $$
    WITH owner AS (
        SELECT r.id, r.execution_root_id FROM run r
        JOIN session s ON (s.application_id,s.id)=(app,r.session_id)
        WHERE (r.application_id,r.id)=(app,owner_run) AND s.split_owner_node_id IS NULL
    )
    SELECT i.run_id, i.id, NULL::jsonb
    FROM owner o JOIN run_input i ON (i.application_id,i.run_id)=(app,o.id)
    WHERE i.id=wanted OR (wanted IS NULL AND i.state='open')
    UNION ALL
    SELECT i.run_id, i.id, jsonb_build_object('agent',e.name,'taskIndex',c.ordinal)
    FROM owner o
    JOIN execution_split_child c ON (c.application_id,c.root_id)=(app,o.execution_root_id)
    JOIN run_input i ON (i.application_id,i.run_id)=(app,c.child_node_id)
    JOIN run r ON (r.application_id,r.id)=(app,i.run_id)
    JOIN session s ON (s.application_id,s.id)=(app,r.session_id)
    JOIN catalog_entry e ON (e.application_id,e.id,e.kind)=(app,(s.agent_identity->>'id')::uuid,'agent')
    WHERE i.source='agent' AND (i.id=wanted OR (wanted IS NULL AND i.state='open'))
      AND question_owner(app,i.run_id)=owner_run
$$;

-- Older binaries reject unknown fields in PendingInput. Keep pending_inputs
-- unchanged for them and for computing the run's own wait reason.
CREATE FUNCTION visible_pending_inputs(app uuid, owner_run uuid) RETURNS jsonb LANGUAGE sql STABLE AS $$
    SELECT coalesce(jsonb_agg(
        jsonb_build_object('inputId',i.id,'toolCallId',i.tool_call_id,'kind',i.kind,
                           'source',i.source,'createdAt',i.created_at,'expiresAt',i.expires_at)
        || CASE WHEN v.origin IS NULL THEN '{}'::jsonb ELSE jsonb_build_object('origin',v.origin) END
        ORDER BY i.created_at,i.id), '[]'::jsonb)
    FROM visible_run_inputs(app,owner_run,NULL) v
    JOIN run_input i ON (i.application_id,i.run_id,i.id)=(app,v.asking_run,v.input_id)
$$;

CREATE OR REPLACE FUNCTION emit_run_input() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    owner_run uuid := CASE WHEN NEW.source='agent' THEN question_owner(NEW.application_id,NEW.run_id)
                           ELSE NEW.run_id END;
    event_name text := CASE WHEN NEW.state='open' THEN 'input.requested' ELSE 'input.resolved' END;
    body jsonb := jsonb_build_object('inputId',NEW.id,'toolCallId',NEW.tool_call_id,'source',NEW.source,'kind',NEW.kind)
        || CASE WHEN NEW.state='open' THEN jsonb_build_object('expiresAt',NEW.expires_at)
                ELSE jsonb_build_object('resolution',NEW.resolution,'resolvedAt',NEW.resolved_at) END;
BEGIN
    WITH seq AS (
        UPDATE run SET last_event_seq=last_event_seq+1, updated_at=clock_timestamp()
        WHERE (application_id,id)=(NEW.application_id,owner_run) RETURNING last_event_seq,workflow_id
    ), advanced AS (
        UPDATE workflow w SET last_event_seq=w.last_event_seq+1, updated_at=clock_timestamp()
        FROM seq,workflow_invocation i WHERE (w.application_id,w.id)=(NEW.application_id,seq.workflow_id) AND w.rust_owned
        AND (i.application_id,i.workflow_id,i.run_id)=(w.application_id,w.id,owner_run) AND i.status='running'
        RETURNING w.id,w.last_event_seq,i.path,w.updated_at
    ), mirrored AS (
        INSERT INTO workflow_event(application_id,workflow_id,seq,type,payload,created_at)
        SELECT NEW.application_id,id,last_event_seq,event_name,body || jsonb_build_object('path',path,'runId',owner_run),updated_at FROM advanced
    ) INSERT INTO run_event(application_id,run_id,seq,type,payload)
      SELECT NEW.application_id,owner_run,last_event_seq,event_name,body FROM seq;
    IF NEW.state<>'open' AND NEW.resolution NOT IN ('approve','approve_always') THEN
        UPDATE gateway_operation SET state='failed' WHERE (application_id,run_id,input_id)=(NEW.application_id,NEW.run_id,NEW.id) AND state='pending';
    END IF;
    RETURN NULL;
END;
$$;
