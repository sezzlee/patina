CREATE TABLE execution_plan (
    application_id uuid NOT NULL,
    root_id uuid NOT NULL,
    id uuid NOT NULL DEFAULT uuidv7(),
    owner_node_id uuid NOT NULL,
    owner_run_id uuid NOT NULL CHECK (owner_run_id=owner_node_id),
    active_revision bigint NOT NULL DEFAULT 1 CHECK (active_revision>0),
    state text NOT NULL DEFAULT 'open' CHECK (state IN ('open','closed')),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    closed_at timestamptz,
    PRIMARY KEY (application_id,root_id,id),
    UNIQUE (application_id,owner_run_id),
    FOREIGN KEY (application_id,root_id,owner_node_id) REFERENCES execution_node,
    FOREIGN KEY (application_id,owner_run_id) REFERENCES run(application_id,id) ON DELETE CASCADE,
    CHECK ((state='closed') = (closed_at IS NOT NULL))
);

-- The immutable execution root supplies tenant and actor. Exclude inline
-- delegates sharing the run and workflow steps backed by a gateway.
CREATE FUNCTION check_plan_owner() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NOT EXISTS (
        SELECT FROM execution_node n JOIN execution_authority a
          ON (a.application_id,a.root_id,a.node_id)=(n.application_id,n.root_id,n.id)
        JOIN run r ON (r.application_id,r.execution_root_id,r.execution_node_id,r.id)=
                      (n.application_id,n.root_id,n.id,n.run_id)
        WHERE (n.application_id,n.root_id,n.id,n.run_id)=
              (NEW.application_id,NEW.root_id,NEW.owner_node_id,NEW.owner_run_id)
          AND n.delegation_id IS NULL AND a.format_version=2 AND a.subject_kind IN ('agent','member')
    ) THEN
        RAISE EXCEPTION 'invalid plan owner' USING ERRCODE='foreign_key_violation';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER check_plan_owner BEFORE INSERT ON execution_plan
    FOR EACH ROW EXECUTE FUNCTION check_plan_owner();
CREATE TRIGGER protect_plan_head BEFORE UPDATE ON execution_plan FOR EACH ROW
    WHEN ((NEW.application_id,NEW.root_id,NEW.id,NEW.owner_node_id,NEW.owner_run_id,NEW.created_at)
       IS DISTINCT FROM (OLD.application_id,OLD.root_id,OLD.id,OLD.owner_node_id,OLD.owner_run_id,OLD.created_at)
       OR OLD.state='closed' OR NEW.active_revision<OLD.active_revision)
    EXECUTE FUNCTION protect_run_node();

CREATE TABLE execution_plan_revision (
    application_id uuid NOT NULL,
    root_id uuid NOT NULL,
    plan_id uuid NOT NULL,
    revision bigint NOT NULL CHECK (revision>0),
    base_revision bigint NOT NULL CHECK (base_revision=revision-1),
    digest text NOT NULL CHECK (digest COLLATE "C" ~ '^sha256:[0-9a-f]{64}$'),
    format_version smallint NOT NULL CHECK (format_version>0),
    definition jsonb NOT NULL CHECK (definition @> jsonb_build_object('formatVersion',format_version)
                                    AND definition @> '{"stages":[]}'),
    snapshot_id uuid,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (application_id,root_id,plan_id,revision),
    FOREIGN KEY (application_id,root_id,plan_id) REFERENCES execution_plan ON DELETE CASCADE,
    FOREIGN KEY (application_id,snapshot_id) REFERENCES execution_snapshot
);
CREATE INDEX execution_plan_snapshot ON execution_plan_revision(application_id,snapshot_id)
    WHERE snapshot_id IS NOT NULL;
ALTER TABLE execution_plan ADD CONSTRAINT execution_plan_active
    FOREIGN KEY (application_id,root_id,id,active_revision) REFERENCES execution_plan_revision
    DEFERRABLE INITIALLY DEFERRED;

-- Stages and tasks share a namespace. An admitted task's original revision
-- pins its position, text and snapshot even as the head advances.
CREATE TABLE execution_plan_step (
    application_id uuid NOT NULL,
    root_id uuid NOT NULL,
    plan_id uuid NOT NULL,
    step_id text NOT NULL CHECK (step_id COLLATE "C" ~ '^[a-z][a-z0-9_]{0,47}$'),
    kind text NOT NULL CHECK (kind IN ('stage','task')),
    logical_work_id uuid NOT NULL DEFAULT uuidv7(),
    first_revision bigint NOT NULL,
    started_revision bigint,
    retired boolean NOT NULL DEFAULT false,
    PRIMARY KEY (application_id,root_id,plan_id,step_id),
    UNIQUE (application_id,root_id,logical_work_id),
    FOREIGN KEY (application_id,root_id,plan_id) REFERENCES execution_plan ON DELETE CASCADE,
    FOREIGN KEY (application_id,root_id,plan_id,first_revision) REFERENCES execution_plan_revision,
    FOREIGN KEY (application_id,root_id,plan_id,started_revision) REFERENCES execution_plan_revision,
    CHECK (started_revision IS NULL OR (kind='task' AND NOT retired AND started_revision>=first_revision))
);
CREATE TRIGGER protect_plan_step BEFORE UPDATE ON execution_plan_step FOR EACH ROW
    WHEN ((NEW.application_id,NEW.root_id,NEW.plan_id,NEW.step_id,NEW.kind,NEW.logical_work_id,NEW.first_revision)
       IS DISTINCT FROM (OLD.application_id,OLD.root_id,OLD.plan_id,OLD.step_id,OLD.kind,OLD.logical_work_id,OLD.first_revision)
       OR OLD.retired OR OLD.started_revision IS NOT NULL)
    EXECUTE FUNCTION protect_run_node();

-- The immutable revision contains the result digest. The request digest
-- covers the supplied remainder, which omits the admitted prefix.
CREATE TABLE execution_plan_receipt (
    application_id uuid NOT NULL,
    root_id uuid NOT NULL,
    plan_id uuid NOT NULL,
    operation_key uuid NOT NULL,
    request_digest text NOT NULL CHECK (request_digest COLLATE "C" ~ '^sha256:[0-9a-f]{64}$'),
    revision bigint NOT NULL,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (application_id,root_id,plan_id,operation_key),
    FOREIGN KEY (application_id,root_id,plan_id,revision) REFERENCES execution_plan_revision ON DELETE CASCADE
);

-- History can disappear only with the owner, including on a cascading delete.
CREATE FUNCTION protect_plan_history() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP='UPDATE' OR EXISTS (
        SELECT FROM execution_plan WHERE (application_id,root_id,id)=(OLD.application_id,OLD.root_id,OLD.plan_id)
    ) THEN
        RAISE EXCEPTION 'immutable plan history' USING ERRCODE='check_violation';
    END IF;
    RETURN OLD;
END;
$$;
CREATE TRIGGER immutable_plan_revision BEFORE UPDATE OR DELETE ON execution_plan_revision
    FOR EACH ROW EXECUTE FUNCTION protect_plan_history();
CREATE TRIGGER immutable_plan_receipt BEFORE UPDATE OR DELETE ON execution_plan_receipt
    FOR EACH ROW EXECUTE FUNCTION protect_plan_history();
CREATE TRIGGER retain_plan_step BEFORE DELETE ON execution_plan_step
    FOR EACH ROW EXECUTE FUNCTION protect_plan_history();

-- Keep the whole tree available for recovery until both lifecycles have ended.
CREATE FUNCTION plan_blocks_retention(app uuid, root uuid) RETURNS boolean LANGUAGE sql STABLE AS $$
    SELECT EXISTS (
        SELECT FROM execution_plan p JOIN execution_root e ON (e.application_id,e.id)=(p.application_id,p.root_id)
        WHERE (p.application_id,p.root_id)=(app,root) AND (p.state='open' OR e.state<>'closed')
    )
$$;
CREATE FUNCTION retain_execution_plan() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF plan_blocks_retention(OLD.application_id,OLD.root_id)
       OR EXISTS (SELECT FROM run WHERE (application_id,id)=(OLD.application_id,OLD.owner_run_id)) THEN
        RAISE EXCEPTION 'plan still retained' USING ERRCODE='check_violation';
    END IF;
    RETURN OLD;
END;
$$;
CREATE TRIGGER retain_execution_plan BEFORE DELETE ON execution_plan
    FOR EACH ROW EXECUTE FUNCTION retain_execution_plan();
