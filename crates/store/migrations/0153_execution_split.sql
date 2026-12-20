CREATE TABLE execution_split (
    application_id uuid NOT NULL,
    root_id uuid NOT NULL,
    id uuid NOT NULL DEFAULT uuidv7(),
    parent_run_id uuid NOT NULL,
    group_key text NOT NULL CHECK (group_key COLLATE "C" ~ '^[A-Za-z0-9_-]{1,48}$'),
    request_digest bytea NOT NULL CHECK (octet_length(request_digest) = 32),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (application_id,root_id,id),
    UNIQUE (application_id,root_id,parent_run_id,group_key),
    UNIQUE (application_id,parent_run_id,root_id,id),
    FOREIGN KEY (application_id,root_id) REFERENCES execution_root,
    FOREIGN KEY (application_id,root_id,parent_run_id) REFERENCES execution_node,
    FOREIGN KEY (application_id,parent_run_id) REFERENCES run(application_id,id) ON DELETE CASCADE
);

CREATE TABLE execution_split_child (
    application_id uuid NOT NULL,
    root_id uuid NOT NULL,
    group_id uuid NOT NULL,
    ordinal smallint NOT NULL CHECK (ordinal BETWEEN 0 AND 7),
    child_node_id uuid NOT NULL,
    agent_name text NOT NULL,
    collected_by text,
    collected_at timestamptz,
    PRIMARY KEY (application_id,root_id,group_id,ordinal),
    UNIQUE (application_id,root_id,child_node_id),
    FOREIGN KEY (application_id,root_id,group_id) REFERENCES execution_split ON DELETE CASCADE,
    FOREIGN KEY (application_id,root_id,child_node_id) REFERENCES execution_node,
    CHECK ((collected_by IS NULL) = (collected_at IS NULL))
);

-- A root can contain several generations of tasks. Only direct children belong to a split.
CREATE FUNCTION check_split_child() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NOT EXISTS (
        SELECT FROM execution_split g JOIN execution_node n
          ON (n.application_id,n.root_id,n.parent_id)=(g.application_id,g.root_id,g.parent_run_id)
        WHERE (g.application_id,g.root_id,g.id,n.id)=(NEW.application_id,NEW.root_id,NEW.group_id,NEW.child_node_id)
          AND n.kind='task' AND n.run_id=n.id
    ) THEN
        RAISE EXCEPTION 'invalid split child' USING ERRCODE='foreign_key_violation';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER check_split_child AFTER INSERT OR UPDATE OF application_id,root_id,group_id,child_node_id
    ON execution_split_child FOR EACH ROW EXECUTE FUNCTION check_split_child();
CREATE TRIGGER protect_split_parent BEFORE UPDATE OF parent_run_id ON execution_split
    FOR EACH ROW WHEN (NEW.parent_run_id <> OLD.parent_run_id) EXECUTE FUNCTION protect_run_node();

ALTER TABLE workflow_call
    ADD COLUMN split_group_id uuid,
    ADD COLUMN split_tasks uuid[],
    ADD CONSTRAINT workflow_call_destination CHECK (
        num_nonnulls(coalesce(child_workflow_id,purged_workflow_id),member_tasks,split_group_id) <= 1
        AND (split_group_id IS NULL) = (split_tasks IS NULL)
        AND (split_group_id IS NULL OR reserved_attempts = 0)
    ) NOT VALID,
    ADD CONSTRAINT workflow_call_split FOREIGN KEY (application_id,parent_run_id,execution_root_id,split_group_id)
        REFERENCES execution_split(application_id,parent_run_id,root_id,id) NOT VALID;

ALTER TABLE session ADD COLUMN split_owner_node_id uuid,
    ADD CONSTRAINT session_split_owner CHECK (split_owner_node_id IS NULL OR workflow_id IS NULL) NOT VALID;

-- The session has no root id. execution_node_run uniquely identifies the
-- owning run node within the application and excludes inline delegates.
CREATE FUNCTION check_split_owner() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NOT EXISTS (
        SELECT FROM execution_node n JOIN execution_root e ON (e.application_id,e.id)=(n.application_id,n.root_id)
        WHERE (n.application_id,n.run_id)=(NEW.application_id,NEW.split_owner_node_id)
          AND n.delegation_id IS NULL AND n.id=n.run_id
          AND (e.tenant_id,e.actor_id)=(NEW.tenant_id,NEW.actor_id)
    ) THEN
        RAISE EXCEPTION 'invalid split owner' USING ERRCODE='foreign_key_violation';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER check_split_owner AFTER INSERT OR UPDATE OF application_id,tenant_id,actor_id,split_owner_node_id
    ON session FOR EACH ROW WHEN (NEW.split_owner_node_id IS NOT NULL) EXECUTE FUNCTION check_split_owner();

-- Internal cleanup must not make an otherwise invisible session discoverable by receipt.
CREATE OR REPLACE FUNCTION record_removed_resource() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF OLD.deletion_requested_at IS NULL THEN RETURN NULL; END IF;
    DELETE FROM settlement_capture c WHERE (c.application_id,c.session_id)=(OLD.application_id,OLD.id);
    DELETE FROM settlement_record r WHERE (r.application_id,r.session_id)=(OLD.application_id,OLD.id);
    IF OLD.split_owner_node_id IS NULL THEN
        INSERT INTO maintenance_receipt (application_id,tenant_id,actor_id,kind,subject_id)
        VALUES (OLD.application_id,OLD.tenant_id,OLD.actor_id,'session',OLD.id)
        ON CONFLICT DO NOTHING;
    END IF;
    RETURN NULL;
END;
$$;

CREATE FUNCTION open_split_owner(app uuid, owner_node uuid) RETURNS boolean LANGUAGE sql STABLE AS $$
    SELECT EXISTS (
        SELECT FROM execution_node n JOIN execution_root e ON (e.application_id,e.id)=(n.application_id,n.root_id)
        WHERE (n.application_id,n.run_id)=(app,owner_node) AND n.delegation_id IS NULL AND e.state<>'closed'
    )
$$;

CREATE FUNCTION open_split_run(app uuid, root uuid, rid uuid) RETURNS boolean LANGUAGE sql STABLE AS $$
    SELECT (EXISTS (SELECT FROM execution_split WHERE (application_id,root_id,parent_run_id)=(app,root,rid))
         OR EXISTS (SELECT FROM execution_split_child WHERE (application_id,root_id,child_node_id)=(app,root,rid)))
       AND EXISTS (SELECT FROM execution_root WHERE (application_id,id)=(app,root) AND state<>'closed')
$$;
