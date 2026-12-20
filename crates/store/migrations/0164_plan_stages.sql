-- A stage keeps its original split, including after the plan head advances.
CREATE TABLE execution_plan_stage (
    application_id uuid NOT NULL,
    root_id uuid NOT NULL,
    plan_id uuid NOT NULL,
    stage_id text NOT NULL,
    revision bigint NOT NULL,
    group_id uuid NOT NULL,
    PRIMARY KEY (application_id,root_id,plan_id,stage_id),
    UNIQUE (application_id,root_id,group_id),
    FOREIGN KEY (application_id,root_id,plan_id,stage_id)
        REFERENCES execution_plan_step ON DELETE CASCADE,
    FOREIGN KEY (application_id,root_id,plan_id,revision)
        REFERENCES execution_plan_revision ON DELETE CASCADE,
    FOREIGN KEY (application_id,root_id,group_id)
        REFERENCES execution_split DEFERRABLE INITIALLY DEFERRED
);

-- A split task has one physical attempt. Its ordinal identifies the immutable
-- child node and run, while collection stays on the original split child.
CREATE TABLE execution_plan_attempt (
    application_id uuid NOT NULL,
    root_id uuid NOT NULL,
    plan_id uuid NOT NULL,
    step_id text NOT NULL,
    group_id uuid NOT NULL,
    ordinal smallint NOT NULL,
    PRIMARY KEY (application_id,root_id,plan_id,step_id),
    UNIQUE (application_id,root_id,group_id,ordinal),
    FOREIGN KEY (application_id,root_id,plan_id,step_id)
        REFERENCES execution_plan_step ON DELETE CASCADE,
    FOREIGN KEY (application_id,root_id,group_id)
        REFERENCES execution_plan_stage (application_id,root_id,group_id) ON DELETE CASCADE,
    FOREIGN KEY (application_id,root_id,group_id,ordinal)
        REFERENCES execution_split_child DEFERRABLE INITIALLY DEFERRED
);

CREATE FUNCTION check_plan_attempt() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NOT EXISTS (
        SELECT FROM execution_plan_stage s
        JOIN execution_plan p ON (p.application_id,p.root_id,p.id,p.active_revision)=
            (s.application_id,s.root_id,s.plan_id,s.revision)
        JOIN execution_plan_revision v ON (v.application_id,v.root_id,v.plan_id,v.revision)=
            (s.application_id,s.root_id,s.plan_id,s.revision)
        JOIN execution_plan_step t ON (t.application_id,t.root_id,t.plan_id,t.started_revision)=
            (s.application_id,s.root_id,s.plan_id,s.revision)
        JOIN execution_split g ON (g.application_id,g.root_id,g.id,g.parent_run_id)=
            (s.application_id,s.root_id,s.group_id,p.owner_run_id)
        JOIN execution_split_child c ON (c.application_id,c.root_id,c.group_id)=(g.application_id,g.root_id,g.id)
        CROSS JOIN LATERAL jsonb_array_elements(v.definition->'stages') AS elements(stage)
        WHERE (s.application_id,s.root_id,s.plan_id,s.group_id,t.step_id,c.ordinal)=
              (NEW.application_id,NEW.root_id,NEW.plan_id,NEW.group_id,NEW.step_id,NEW.ordinal)
          AND stage->>'id'=s.stage_id AND stage->'tasks'->c.ordinal::int->>'id'=t.step_id
          AND stage->'tasks'->c.ordinal::int->>'agent'=c.agent_name
    ) THEN
        RAISE EXCEPTION 'invalid plan attempt' USING ERRCODE='foreign_key_violation';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER check_plan_attempt BEFORE INSERT ON execution_plan_attempt
    FOR EACH ROW EXECUTE FUNCTION check_plan_attempt();

-- The stage is inserted before its attempts. A partial set would advance the
-- amendment frontier without freezing the corresponding whole stage.
CREATE FUNCTION check_plan_stage_width() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF EXISTS (
        SELECT FROM execution_plan_stage s
        WHERE (s.application_id,s.root_id,s.group_id)=(NEW.application_id,NEW.root_id,NEW.group_id)
    ) AND NOT EXISTS (
        SELECT FROM execution_plan_revision v
        CROSS JOIN LATERAL jsonb_array_elements(v.definition->'stages') AS elements(stage)
        WHERE (v.application_id,v.root_id,v.plan_id,v.revision) =
              (NEW.application_id,NEW.root_id,NEW.plan_id,NEW.revision)
          AND stage->>'id'=NEW.stage_id
          AND jsonb_array_length(stage->'tasks')=(
              SELECT count(*) FROM execution_plan_attempt a
              WHERE (a.application_id,a.root_id,a.group_id)=(NEW.application_id,NEW.root_id,NEW.group_id))
          AND jsonb_array_length(stage->'tasks')=(
              SELECT count(*) FROM execution_split_child c
              WHERE (c.application_id,c.root_id,c.group_id)=(NEW.application_id,NEW.root_id,NEW.group_id))
    ) THEN
        RAISE EXCEPTION 'incomplete plan stage' USING ERRCODE='check_violation';
    END IF;
    RETURN NULL;
END;
$$;
CREATE CONSTRAINT TRIGGER check_plan_stage_width AFTER INSERT ON execution_plan_stage
    DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION check_plan_stage_width();

CREATE TRIGGER immutable_plan_stage BEFORE UPDATE OR DELETE ON execution_plan_stage
    FOR EACH ROW EXECUTE FUNCTION protect_plan_history();
CREATE TRIGGER immutable_plan_attempt BEFORE UPDATE OR DELETE ON execution_plan_attempt
    FOR EACH ROW EXECUTE FUNCTION protect_plan_history();

CREATE TRIGGER protect_split_child_identity
    BEFORE UPDATE OF application_id,root_id,group_id,ordinal,child_node_id,agent_name ON execution_split_child
    FOR EACH ROW WHEN ((NEW.application_id,NEW.root_id,NEW.group_id,NEW.ordinal,NEW.child_node_id,NEW.agent_name)
        IS DISTINCT FROM (OLD.application_id,OLD.root_id,OLD.group_id,OLD.ordinal,OLD.child_node_id,OLD.agent_name))
    EXECUTE FUNCTION protect_run_node();

CREATE TRIGGER protect_split_receipt
    BEFORE UPDATE OF group_key,request_digest ON execution_split
    FOR EACH ROW WHEN ((NEW.group_key,NEW.request_digest) IS DISTINCT FROM (OLD.group_key,OLD.request_digest))
    EXECUTE FUNCTION protect_run_node();
