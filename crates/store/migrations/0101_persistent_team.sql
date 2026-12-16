-- A member's address is its pinned session. The actor remains the human owner.
CREATE TABLE team (
    application_id uuid NOT NULL REFERENCES application(id) ON DELETE CASCADE,
    id uuid NOT NULL,
    tenant_id text NOT NULL,
    actor_id text NOT NULL,
    limits jsonb NOT NULL,
    PRIMARY KEY(application_id,id)
);
CREATE TABLE team_member (
    application_id uuid NOT NULL,
    team_id uuid NOT NULL,
    session_id uuid NOT NULL,
    name text NOT NULL,
    can_send boolean NOT NULL,
    can_wake boolean NOT NULL,
    can_assign boolean NOT NULL,
    revoked boolean NOT NULL DEFAULT false,
    PRIMARY KEY(application_id,session_id),
    UNIQUE(application_id,team_id,name),
    FOREIGN KEY(application_id,team_id) REFERENCES team ON DELETE CASCADE,
    FOREIGN KEY(application_id,session_id) REFERENCES session(application_id,id) ON DELETE CASCADE
);
CREATE TABLE team_job (
    application_id uuid NOT NULL,
    team_id uuid NOT NULL,
    id uuid NOT NULL,
    turns_left integer NOT NULL CHECK(turns_left >= 0),
    deadline_at timestamptz NOT NULL,
    paused_budget interval,
    closed boolean NOT NULL DEFAULT false,
    PRIMARY KEY(application_id,id),
    FOREIGN KEY(application_id,team_id) REFERENCES team ON DELETE CASCADE
);
CREATE INDEX open_team_jobs ON team_job(application_id,deadline_at) WHERE NOT closed;
CREATE TRIGGER close_team_credit AFTER UPDATE OF closed ON team_job FOR EACH ROW
WHEN (NEW.closed AND NOT OLD.closed) EXECUTE FUNCTION close_workflow_credit();

-- Keep the outcome independently of run retention. A stopped root is also
-- durable cancellation intent. Never lock children in a parent trigger.
CREATE TABLE team_turn (
    application_id uuid NOT NULL,
    root_id uuid NOT NULL,
    run_id uuid NOT NULL,
    session_id uuid NOT NULL,
    sender_run_id uuid,
    task_key text,
    digest bytea,
    collected boolean NOT NULL DEFAULT false,
    stopped boolean NOT NULL DEFAULT false,
    outcome jsonb,
    PRIMARY KEY(application_id,run_id),
    UNIQUE(application_id,sender_run_id,task_key),
    FOREIGN KEY(application_id,root_id) REFERENCES team_job ON DELETE CASCADE
);
CREATE INDEX team_siblings ON team_turn(application_id,root_id);
CREATE FUNCTION record_team_outcome() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    UPDATE team_turn SET stopped=stopped OR NEW.cancel_requested_at IS NOT NULL OR NEW.status IN ('failed','cancelled','needs_attention'),
        outcome=CASE WHEN NEW.status IN ('succeeded','failed','cancelled','needs_attention') THEN
            jsonb_build_object('runId',NEW.id,'status',NEW.status,'text',left(NEW.result->>'text',4096),'error',NEW.failure_code) END
    WHERE (application_id,run_id)=(NEW.application_id,NEW.id);
    RETURN NULL;
END;
$$;
CREATE TRIGGER record_team_outcome AFTER UPDATE OF status,cancel_requested_at ON run FOR EACH ROW
WHEN (NEW.cancel_requested_at IS NOT NULL OR NEW.status IN ('succeeded','failed','cancelled','needs_attention'))
EXECUTE FUNCTION record_team_outcome();

CREATE TABLE team_message (
    application_id uuid NOT NULL,
    id uuid NOT NULL,
    recipient uuid NOT NULL,
    seq bigint NOT NULL,
    sender uuid NOT NULL,
    sender_run_id uuid NOT NULL,
    root_id uuid NOT NULL,
    key text NOT NULL,
    digest bytea NOT NULL,
    body text,
    delivered boolean NOT NULL DEFAULT false,
    PRIMARY KEY(application_id,id),
    UNIQUE(application_id,recipient,seq),
    UNIQUE(application_id,sender_run_id,key),
    FOREIGN KEY(application_id,recipient) REFERENCES team_member ON DELETE CASCADE,
    FOREIGN KEY(application_id,sender) REFERENCES team_member ON DELETE CASCADE
);
CREATE INDEX team_message_budget ON team_message(application_id,root_id);
CREATE TABLE team_share (
    application_id uuid NOT NULL,
    id uuid NOT NULL,
    source uuid NOT NULL,
    finding text,
    path text,
    object_key text,
    sha256 bytea,
    PRIMARY KEY(application_id,id),
    FOREIGN KEY(application_id,source) REFERENCES team_member ON DELETE CASCADE,
    CHECK ((finding IS NOT NULL) <> (path IS NOT NULL))
);
CREATE INDEX team_share_source ON team_share(application_id,source);

-- Both destinations use exactly the same encrypted checkpoint, generation,
-- cancel, expiry, wake and fenced consumption protocol.
ALTER TABLE workflow_call ADD COLUMN member_tasks uuid[], ADD COLUMN wait_any boolean;

CREATE FUNCTION team_can_dispatch(app uuid, candidate uuid) RETURNS boolean LANGUAGE sql STABLE AS $$
    SELECT NOT EXISTS (
        SELECT FROM team_turn x JOIN team_job j ON (j.application_id,j.id)=(x.application_id,x.root_id)
        JOIN team t ON (t.application_id,t.id)=(j.application_id,j.team_id)
        JOIN team_turn root ON (root.application_id,root.run_id)=(x.application_id,x.root_id)
        WHERE (x.application_id,x.run_id)=(app,candidate)
        AND (root.stopped OR j.closed OR workflow_deadline(j.deadline_at,j.paused_budget)<=statement_timestamp()
          OR (SELECT count(*) FROM team_turn y JOIN run r ON (r.application_id,r.id)=(y.application_id,y.run_id)
              WHERE (y.application_id,y.root_id)=(app,j.id) AND y.run_id<>candidate
                AND (r.status='running' OR r.box_preparation_expires_at>statement_timestamp())) >= (t.limits->>'maxParallel')::int)
    )
$$;

-- Serialize overlapping human waits. Only a parked member join borrows the
-- job clock. A mirrored pause is not itself a human input.
CREATE FUNCTION team_input_pause() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    job uuid;
    remaining interval;
    deadline timestamptz;
BEGIN
    SELECT x.root_id INTO job FROM team_turn x WHERE (x.application_id,x.run_id)=(NEW.application_id,NEW.id);
    IF NOT FOUND OR EXISTS (SELECT FROM workflow_call c WHERE (c.application_id,c.parent_run_id,c.wait_generation)=
        (NEW.application_id,NEW.id,NEW.wait_generation) AND c.member_tasks IS NOT NULL) THEN RETURN NULL; END IF;
    -- Shared order: parked lead run, root team_turn, team_job. A pause
    -- skips the turn. Never wait for the lead while holding the clock.
    -- If the lead parks while we wait for the clock, roll back just the
    -- clock lock and retry with that newly parked lead locked first.
    LOOP
        PERFORM FROM run p JOIN workflow_call c ON (c.application_id,c.parent_run_id,c.wait_generation)=
            (p.application_id,p.id,p.wait_generation)
        WHERE (p.application_id,p.id)=(NEW.application_id,job) AND p.status='waiting_mcp_task'
          AND c.member_tasks IS NOT NULL AND c.state='waiting' FOR NO KEY UPDATE OF p;
        BEGIN
            SELECT paused_budget INTO remaining FROM team_job
            WHERE (application_id,id)=(NEW.application_id,job) FOR NO KEY UPDATE;
            PERFORM FROM run p JOIN workflow_call c ON (c.application_id,c.parent_run_id,c.wait_generation)=
                (p.application_id,p.id,p.wait_generation)
            WHERE (p.application_id,p.id)=(NEW.application_id,job) AND p.status='waiting_mcp_task'
              AND c.member_tasks IS NOT NULL AND c.state='waiting' FOR NO KEY UPDATE OF p NOWAIT;
            EXIT;
        EXCEPTION WHEN lock_not_available THEN
            NULL;
        END;
    END LOOP;
    IF NEW.paused_budget IS NOT NULL AND NEW.status IN ('running','waiting_mcp_task') THEN
        IF remaining IS NOT NULL THEN RETURN NULL; END IF;
        UPDATE team_job SET paused_budget=deadline_at-statement_timestamp()
        WHERE (application_id,id)=(NEW.application_id,job) AND deadline_at>statement_timestamp()
        RETURNING paused_budget INTO remaining;
        IF NOT FOUND THEN RETURN NULL; END IF;
    ELSE
        IF remaining IS NULL OR EXISTS (
            SELECT FROM team_turn x JOIN run r ON (r.application_id,r.id)=(x.application_id,x.run_id)
            WHERE (x.application_id,x.root_id)=(NEW.application_id,job)
              AND r.status IN ('running','waiting_mcp_task') AND r.paused_budget IS NOT NULL
              AND NOT EXISTS (
                  SELECT FROM workflow_call c
                  WHERE (c.application_id,c.parent_run_id,c.wait_generation)=(r.application_id,r.id,r.wait_generation)
                    AND c.member_tasks IS NOT NULL
              )
        ) THEN RETURN NULL; END IF;
        UPDATE team_job SET deadline_at=clock_timestamp()+paused_budget,paused_budget=NULL
        WHERE (application_id,id)=(NEW.application_id,job) RETURNING deadline_at,paused_budget INTO deadline,remaining;
    END IF;
    UPDATE run p SET execution_deadline_at=deadline, paused_budget=remaining FROM workflow_call c
    WHERE (p.application_id,p.id)=(NEW.application_id,job) AND p.status='waiting_mcp_task'
      AND (c.application_id,c.parent_run_id,c.wait_generation)=(p.application_id,p.id,p.wait_generation)
      AND c.member_tasks IS NOT NULL AND c.state='waiting' AND p.cancel_requested_at IS NULL;
    RETURN NULL;
END;
$$;
CREATE TRIGGER team_input_pause AFTER UPDATE OF paused_budget,status ON run FOR EACH ROW
WHEN (OLD.paused_budget IS DISTINCT FROM NEW.paused_budget OR
      (OLD.paused_budget IS NOT NULL AND NEW.status NOT IN ('running','waiting_mcp_task')))
EXECUTE FUNCTION team_input_pause();

-- Revoke cached workspaces even if the box is still in use at cutover.
ALTER TABLE session_box ADD COLUMN retire_on_stop boolean NOT NULL DEFAULT false;
CREATE FUNCTION retire_team_box() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    NEW.state := 'evicting';
    RETURN NEW;
END;
$$;
CREATE TRIGGER retire_team_box BEFORE UPDATE OF state ON session_box FOR EACH ROW
WHEN (NEW.retire_on_stop AND NEW.state='stopped') EXECUTE FUNCTION retire_team_box();
