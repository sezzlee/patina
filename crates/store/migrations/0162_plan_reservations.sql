-- Revision one is creation. The monotone head already counts accepted
-- amendments, independently of receipts and of how many stages remain.
ALTER TABLE execution_plan ADD COLUMN amendment_limit smallint NOT NULL DEFAULT 6;
CREATE TRIGGER pin_plan_allowance BEFORE UPDATE OF amendment_limit ON execution_plan
    FOR EACH ROW WHEN (NEW.amendment_limit<>OLD.amendment_limit) EXECUTE FUNCTION protect_run_node();

-- A stage needs one depth edge. Width is a queue size, never slot occupancy.
-- Lineage is immutable and leaf first, so the first node owes children and
-- every node in the array owes descendants.
CREATE TABLE execution_plan_reservation (
    application_id uuid NOT NULL,
    root_id uuid NOT NULL,
    plan_id uuid NOT NULL,
    stage_id text NOT NULL,
    ordinal smallint NOT NULL CHECK (ordinal BETWEEN 0 AND 7),
    tasks smallint NOT NULL CHECK (tasks BETWEEN 1 AND 8),
    lineage uuid[] NOT NULL CHECK (cardinality(lineage)>0 AND lineage[cardinality(lineage)]=root_id),
    PRIMARY KEY (application_id,root_id,plan_id,ordinal),
    UNIQUE (application_id,root_id,plan_id,stage_id),
    FOREIGN KEY (application_id,root_id,plan_id,stage_id)
        REFERENCES execution_plan_step ON DELETE CASCADE
);

-- Conversion preserves the minimum model counts until the beneficiary
-- actually authorizes a call. A sibling cannot take a queued child's turn.
CREATE TABLE execution_plan_call (
    application_id uuid NOT NULL,
    root_id uuid NOT NULL,
    node_id uuid NOT NULL,
    plan_id uuid NOT NULL,
    stage_id text NOT NULL,
    lineage uuid[] NOT NULL CHECK (lineage[1]=node_id AND lineage[cardinality(lineage)]=root_id),
    PRIMARY KEY (application_id,root_id,node_id,plan_id,stage_id),
    FOREIGN KEY (application_id,root_id,node_id) REFERENCES execution_node,
    FOREIGN KEY (application_id,root_id,plan_id,stage_id)
        REFERENCES execution_plan_step ON DELETE CASCADE
);

CREATE FUNCTION plan_model_reserved(app uuid, root uuid, replacing uuid DEFAULT NULL)
RETURNS bigint LANGUAGE sql STABLE AS $$
    SELECT coalesce(sum(tasks+1),0) + (SELECT count(*) FROM execution_plan_call
        WHERE (application_id,root_id)=(app,root))
    FROM execution_plan_reservation
    WHERE (application_id,root_id)=(app,root) AND plan_id IS DISTINCT FROM replacing
$$;

-- Completion releases only the owner. Cancellation also stops its subtree.
-- Keep the plan history and its separate retention lifecycle intact.
CREATE FUNCTION release_plan_capacity(app uuid, root uuid, owner uuid, subtree boolean)
RETURNS void LANGUAGE sql AS $$
    DELETE FROM execution_plan_reservation WHERE (application_id,root_id)=(app,root)
        AND (lineage[1]=owner OR (subtree AND owner=ANY(lineage)));
    DELETE FROM execution_plan_call WHERE (application_id,root_id)=(app,root)
        AND (node_id=owner OR (subtree AND owner=ANY(lineage)))
$$;

CREATE FUNCTION release_node_plans() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    PERFORM release_plan_capacity(NEW.application_id,NEW.root_id,NEW.id,NEW.cancel_requested_at IS NOT NULL);
    RETURN NULL;
END;
$$;
CREATE TRIGGER release_node_plans AFTER UPDATE OF completed_at,cancel_requested_at ON execution_node
    FOR EACH ROW WHEN ((NEW.completed_at IS NOT NULL AND OLD.completed_at IS NULL)
        OR (NEW.cancel_requested_at IS NOT NULL AND OLD.cancel_requested_at IS NULL))
    EXECUTE FUNCTION release_node_plans();

CREATE FUNCTION release_root_plans() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    PERFORM release_plan_capacity(NEW.application_id,NEW.id,NEW.id,true);
    RETURN NULL;
END;
$$;
CREATE TRIGGER release_root_plans AFTER UPDATE OF state ON execution_root
    FOR EACH ROW WHEN (OLD.ledger_format=2 AND OLD.state='open' AND NEW.state<>'open')
    EXECUTE FUNCTION release_root_plans();

CREATE FUNCTION release_closed_plan() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    DELETE FROM execution_plan_reservation
        WHERE (application_id,root_id,plan_id)=(NEW.application_id,NEW.root_id,NEW.id);
    DELETE FROM execution_plan_call
        WHERE (application_id,root_id,plan_id,node_id)=(NEW.application_id,NEW.root_id,NEW.id,NEW.owner_node_id);
    RETURN NULL;
END;
$$;
CREATE TRIGGER release_closed_plan AFTER UPDATE OF state ON execution_plan
    FOR EACH ROW WHEN (NEW.state='closed') EXECUTE FUNCTION release_closed_plan();
