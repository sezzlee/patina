DROP TRIGGER run_mirror_request_digest ON run;
DROP FUNCTION mirror_run_request_digest();
ALTER TABLE run DROP COLUMN limit_aware_digest,
    ADD COLUMN input_wait_ms integer NOT NULL DEFAULT 86400000,
    ADD COLUMN wait_generation uuid,
    ADD COLUMN paused_budget interval,
    ADD COLUMN sealed_continuation text,
    ADD CONSTRAINT run_input_wait_range CHECK (input_wait_ms BETWEEN 1 AND 604800000) NOT VALID;
ALTER TABLE application ADD COLUMN max_input_wait_ms integer NOT NULL DEFAULT 604800000,
    ADD CONSTRAINT application_input_wait_range CHECK (max_input_wait_ms BETWEEN 1 AND 604800000) NOT VALID;

CREATE TABLE run_input (
    application_id uuid NOT NULL, run_id uuid NOT NULL, id uuid NOT NULL,
    tool_call_id uuid NOT NULL, wait_generation uuid NOT NULL,
    origin_attempt_id uuid NOT NULL, origin_fence integer NOT NULL, server_id uuid,
    source text NOT NULL, kind text NOT NULL, round smallint NOT NULL CHECK (round BETWEEN 1 AND 8),
    request_key text NOT NULL CHECK (octet_length(request_key) BETWEEN 1 AND 128),
    sealed_request text NOT NULL CHECK (sealed_request LIKE 'v1.%'),
    request_digest bytea NOT NULL CHECK (octet_length(request_digest)=32),
    state text NOT NULL DEFAULT 'open', resolution text, sealed_answer text CHECK (sealed_answer LIKE 'v1.%'),
    answer_digest bytea CHECK (octet_length(answer_digest)=32), receipt jsonb,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(), expires_at timestamptz NOT NULL, resolved_at timestamptz,
    PRIMARY KEY (application_id,run_id,id),
    UNIQUE (application_id,run_id,wait_generation,request_key),
    FOREIGN KEY (application_id,run_id) REFERENCES run(application_id,id) ON DELETE CASCADE,
    CHECK ((source IN ('mcp_elicitation','external_mcp_write')) = (server_id IS NOT NULL)),
    CHECK ((source='agent' AND kind IN ('text','choice')) OR
           (source IN ('gateway','external_mcp_write') AND kind='approval') OR
           (source='mcp_elicitation' AND kind IN ('form','url'))),
    CHECK ((state='open')=(resolved_at IS NULL) AND (state='open')=(resolution IS NULL)
       AND (state='open')=(receipt IS NULL) AND (state='answered')=(sealed_answer IS NOT NULL)
       AND (state='answered')=(answer_digest IS NOT NULL)),
    CHECK (state='open' OR (state='answered' AND resolution IN ('approve','approve_always','answer','accept','cancel','decline'))
       OR (state='expired' AND resolution='expired') OR (state='closed' AND resolution IN ('revoked','run_cancelled','terminated')))
);
CREATE INDEX run_input_due ON run_input(expires_at,id) WHERE state='open';
CREATE INDEX run_input_server ON run_input(application_id,server_id,run_id,wait_generation) WHERE server_id IS NOT NULL;
ALTER TABLE gateway_operation ADD COLUMN input_id uuid, ADD COLUMN consent_digest bytea,
    ADD CONSTRAINT gateway_input_fk FOREIGN KEY (application_id,run_id,input_id) REFERENCES run_input(application_id,run_id,id) NOT VALID,
    DROP CONSTRAINT gateway_write_binding,
    ADD CONSTRAINT gateway_write_binding CHECK (
        effect <> 'write' OR ((approval_id IS NOT NULL OR (octet_length(consent_digest)=32 AND consent_digest IS NOT NULL AND (input_id IS NOT NULL OR server_id IS NOT NULL))) AND tool_call_id IS NOT NULL
          AND tool_name IS NOT NULL AND arguments_sha256 IS NOT NULL AND octet_length(arguments_sha256)=32
          AND CASE WHEN server_id IS NULL THEN registration_generation IS NOT NULL AND grant_generation IS NOT NULL AND connection_id IS NULL
                   ELSE connection_id IS NOT NULL AND registration_generation IS NULL AND grant_generation IS NULL END)
    ) NOT VALID;

CREATE FUNCTION resolve_run_input() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF OLD.state <> 'open' OR NEW.state='open' OR
       (to_jsonb(OLD) - ARRAY['state','resolution','sealed_answer','answer_digest','resolved_at','receipt']) IS DISTINCT FROM
       (to_jsonb(NEW) - ARRAY['state','resolution','sealed_answer','answer_digest','resolved_at','receipt']) THEN
        RAISE EXCEPTION 'invalid input transition';
    END IF;
    NEW.resolved_at := clock_timestamp();
    IF NEW.state='answered' AND NEW.resolved_at >= NEW.expires_at THEN
        NEW.state := 'expired'; NEW.resolution := 'expired'; NEW.sealed_answer := NULL; NEW.answer_digest := NULL;
    END IF;
    NEW.receipt := jsonb_build_object('inputId',NEW.id,'runId',NEW.run_id,'state',NEW.state,'resolution',NEW.resolution,'resolvedAt',NEW.resolved_at);
    RETURN NEW;
END;
$$;
CREATE TRIGGER resolve_input BEFORE UPDATE ON run_input FOR EACH ROW EXECUTE FUNCTION resolve_run_input();

CREATE FUNCTION emit_run_input() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    event_name text := CASE WHEN NEW.state='open' THEN 'input.requested' ELSE 'input.resolved' END;
    body jsonb := jsonb_build_object('inputId',NEW.id,'toolCallId',NEW.tool_call_id,'source',NEW.source,'kind',NEW.kind)
        || CASE WHEN NEW.state='open' THEN jsonb_build_object('expiresAt',NEW.expires_at)
                ELSE jsonb_build_object('resolution',NEW.resolution,'resolvedAt',NEW.resolved_at) END;
BEGIN
    WITH seq AS (
        UPDATE run SET last_event_seq=last_event_seq+1, updated_at=clock_timestamp()
        WHERE (application_id,id)=(NEW.application_id,NEW.run_id) RETURNING last_event_seq,workflow_id
    ), advanced AS (
        UPDATE workflow w SET last_event_seq=w.last_event_seq+1, updated_at=clock_timestamp()
        FROM seq,workflow_invocation i WHERE (w.application_id,w.id)=(NEW.application_id,seq.workflow_id) AND w.rust_owned
        AND (i.application_id,i.workflow_id,i.run_id)=(w.application_id,w.id,NEW.run_id) AND i.status='running'
        RETURNING w.id,w.last_event_seq,i.path,w.updated_at
    ), mirrored AS (
        INSERT INTO workflow_event(application_id,workflow_id,seq,type,payload,created_at)
        SELECT NEW.application_id,id,last_event_seq,event_name,body || jsonb_build_object('path',path,'runId',NEW.run_id),updated_at FROM advanced
    ) INSERT INTO run_event(application_id,run_id,seq,type,payload)
      SELECT NEW.application_id,NEW.run_id,last_event_seq,event_name,body FROM seq;
    IF NEW.state<>'open' AND NEW.resolution NOT IN ('approve','approve_always') THEN
        UPDATE gateway_operation SET state='failed' WHERE (application_id,run_id,input_id)=(NEW.application_id,NEW.run_id,NEW.id) AND state='pending';
    END IF;
    RETURN NULL;
END;
$$;
CREATE TRIGGER input_event AFTER INSERT OR UPDATE ON run_input FOR EACH ROW EXECUTE FUNCTION emit_run_input();
CREATE FUNCTION close_run_inputs() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    UPDATE run_input SET state='closed', resolution=CASE WHEN NEW.status='cancelled' THEN 'run_cancelled' ELSE 'terminated' END
    WHERE (application_id,run_id)=(NEW.application_id,NEW.id) AND state='open';
    UPDATE gateway_operation SET state='failed' WHERE (application_id,run_id)=(NEW.application_id,NEW.id) AND state='pending';
    RETURN NULL;
END;
$$;
CREATE TRIGGER close_inputs AFTER UPDATE OF status ON run FOR EACH ROW
WHEN (NEW.status IN ('succeeded','failed','cancelled','needs_attention') AND NEW.status IS DISTINCT FROM OLD.status)
EXECUTE FUNCTION close_run_inputs();


CREATE FUNCTION parked_tool_call(app uuid, owner_run uuid) RETURNS uuid LANGUAGE sql STABLE AS $$
    SELECT COALESCE(
        (SELECT tool_call_id FROM run_mcp_task
         WHERE (application_id, run_id) = (app, owner_run) AND phase IN ('working', 'ready')),
        (SELECT i.tool_call_id FROM run r JOIN run_input i
           ON (i.application_id, i.run_id, i.wait_generation) = (r.application_id, r.id, r.wait_generation)
         WHERE (r.application_id, r.id) = (app, owner_run) AND r.sealed_continuation IS NOT NULL
         LIMIT 1)
    )
$$;

CREATE FUNCTION pending_inputs(app uuid, owner_run uuid) RETURNS jsonb LANGUAGE sql STABLE AS $$
    SELECT COALESCE(jsonb_agg(jsonb_build_object('inputId',id,'toolCallId',tool_call_id,'kind',kind,'source',source,'createdAt',created_at,'expiresAt',expires_at) ORDER BY created_at,id),'[]'::jsonb)
    FROM run_input WHERE (application_id,run_id)=(app,owner_run) AND state='open'
$$;
