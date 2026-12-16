-- A catalog snapshot can be shared by many admissions. Bind policy to each
-- use of that snapshot, never to the mutable application or session.
ALTER TABLE application ADD COLUMN execution_policy_version text;
ALTER TABLE run
    ADD COLUMN workflow_step_ordinal integer,
    ADD COLUMN workflow_step_attempt integer,
    ADD COLUMN execution_policy_version text NOT NULL DEFAULT 'legacy-v1',
    ADD COLUMN experiment_variant_id text,
    ADD COLUMN execution_root_id uuid,
    ADD COLUMN execution_parent_run_id uuid;
ALTER TABLE workflow
    ADD COLUMN execution_policy_version text NOT NULL DEFAULT 'legacy-v1',
    ADD COLUMN experiment_variant_id text,
    ADD COLUMN execution_root_id uuid,
    ADD COLUMN execution_parent_run_id uuid;

-- NULL roots predate this migration. Resolve them without rewriting run.
CREATE FUNCTION prior_run_root(app uuid, rid uuid) RETURNS uuid LANGUAGE sql STABLE AS $$
    SELECT coalesce(t.root_id, w.execution_root_id, p.execution_root_id, pt.root_id,
                    c.parent_run_id, r.workflow_id, r.id)
    FROM run r
    LEFT JOIN team_turn t ON (t.application_id,t.run_id)=(app,r.id)
    LEFT JOIN workflow w ON (w.application_id,w.id)=(app,r.workflow_id)
    LEFT JOIN workflow_call c ON (c.application_id,c.child_workflow_id)=(app,w.id)
    LEFT JOIN run p ON (p.application_id,p.id)=(app,c.parent_run_id)
    LEFT JOIN team_turn pt ON (pt.application_id,pt.run_id)=(app,p.id)
    WHERE (r.application_id,r.id)=(app,rid)
$$;

CREATE FUNCTION pin_execution() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.execution_parent_run_id IS NOT NULL THEN
        SELECT r.execution_policy_version, r.experiment_variant_id,
               coalesce(r.execution_root_id,prior_run_root(NEW.application_id,r.id))
        INTO STRICT NEW.execution_policy_version, NEW.experiment_variant_id, NEW.execution_root_id
        FROM run r WHERE (r.application_id,r.id)=(NEW.application_id,NEW.execution_parent_run_id);
    ELSIF TG_ARGV[0] = 'step' THEN
        SELECT w.execution_policy_version, w.experiment_variant_id,
               coalesce(w.execution_root_id,prior_run_root(w.application_id,c.parent_run_id),w.id)
        INTO STRICT NEW.execution_policy_version, NEW.experiment_variant_id, NEW.execution_root_id
        FROM workflow w LEFT JOIN workflow_call c
          ON (c.application_id,c.child_workflow_id)=(w.application_id,w.id)
        WHERE (w.application_id,w.id)=(NEW.application_id,NEW.workflow_id);
    ELSE
        NEW.execution_root_id := NEW.id;
        SELECT coalesce(a.execution_policy_version, NEW.execution_policy_version)
        INTO STRICT NEW.execution_policy_version FROM application a WHERE a.id=NEW.application_id;
    END IF;
    IF NEW.snapshot_id IS NOT NULL THEN
        NEW.execution_digest := sha256(NEW.execution_digest || convert_to(NEW.execution_policy_version,'UTF8'));
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER pin_run BEFORE INSERT ON run FOR EACH ROW
    WHEN (NEW.workflow_id IS NULL) EXECUTE FUNCTION pin_execution();
CREATE TRIGGER pin_step BEFORE INSERT ON run FOR EACH ROW
    WHEN (NEW.workflow_id IS NOT NULL) EXECUTE FUNCTION pin_execution('step');
CREATE TRIGGER pin_workflow BEFORE INSERT ON workflow FOR EACH ROW EXECUTE FUNCTION pin_execution();

CREATE FUNCTION immutable_execution() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF (NEW.execution_policy_version,NEW.experiment_variant_id,NEW.execution_root_id,NEW.execution_parent_run_id)
        IS DISTINCT FROM (OLD.execution_policy_version,OLD.experiment_variant_id,OLD.execution_root_id,OLD.execution_parent_run_id) THEN
        RAISE EXCEPTION 'immutable execution';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER immutable_run_policy BEFORE UPDATE OF execution_policy_version,experiment_variant_id,execution_root_id,execution_parent_run_id
    ON run FOR EACH ROW EXECUTE FUNCTION immutable_execution();
CREATE TRIGGER immutable_workflow_policy BEFORE UPDATE OF execution_policy_version,experiment_variant_id,execution_root_id,execution_parent_run_id
    ON workflow FOR EACH ROW EXECUTE FUNCTION immutable_execution();

-- Older binaries have no version filter in their ranking query.
CREATE FUNCTION guard_execution_claim() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NOT EXISTS (
        SELECT FROM worker_registration w
        WHERE w.instance_id=NEW.lease_owner::uuid AND w.expires_at>statement_timestamp()
          AND w.adapters->'patina'->'executionPolicyVersions' ? NEW.execution_policy_version
    ) THEN RETURN NULL; END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER guard_execution_claim BEFORE UPDATE OF status ON run FOR EACH ROW
    WHEN (OLD.status='queued' AND NEW.status='running' AND OLD.execution_policy_version <> 'legacy-v1')
    EXECUTE FUNCTION guard_execution_claim();

ALTER TABLE operator_model_call
    ADD COLUMN execution_root_id uuid,
    ADD COLUMN execution_policy_version text NOT NULL DEFAULT 'legacy-v1',
    ADD COLUMN experiment_variant_id text,
    ADD COLUMN purpose text,
    ADD COLUMN finish_reasons text[],
    ADD COLUMN stop_reason text,
    ADD COLUMN truncated boolean,
    ADD COLUMN prefix_sha256 text,
    ADD COLUMN prefix_bytes bigint;

CREATE TABLE run_intervention (
    application_id uuid NOT NULL, run_id uuid NOT NULL,
    kind text NOT NULL, occurrences bigint NOT NULL DEFAULT 1,
    PRIMARY KEY (application_id,run_id,kind),
    FOREIGN KEY (application_id,run_id) REFERENCES run(application_id,id) ON DELETE CASCADE
);
CREATE FUNCTION count_intervention() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO run_intervention(application_id,run_id,kind)
    VALUES (NEW.application_id,NEW.run_id,NEW.kind)
    ON CONFLICT (application_id,run_id,kind) DO UPDATE SET occurrences=run_intervention.occurrences+1;
    RETURN NULL;
END;
$$;
CREATE TRIGGER count_intervention AFTER INSERT ON run_control FOR EACH ROW
    WHEN (NEW.kind <> 'observation') EXECUTE FUNCTION count_intervention();

CREATE TABLE run_tool_evidence (
    application_id uuid NOT NULL, run_id uuid NOT NULL, id uuid NOT NULL,
    execution_root_id uuid NOT NULL, execution_policy_version text NOT NULL,
    attempt_id uuid NOT NULL, delegation_id uuid, name text NOT NULL,
    argument_sha256 text NOT NULL, argument_bytes bigint NOT NULL,
    outcome_sha256 text, outcome_bytes bigint, status text,
    started_at timestamptz NOT NULL DEFAULT clock_timestamp(), finished_at timestamptz,
    PRIMARY KEY (application_id,run_id,id),
    FOREIGN KEY (application_id,run_id) REFERENCES run(application_id,id) ON DELETE CASCADE
);
