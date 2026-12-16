CREATE TABLE execution_snapshot (
    application_id uuid NOT NULL REFERENCES application(id) ON DELETE CASCADE,
    id uuid DEFAULT uuidv7(),
    digest text NOT NULL,
    manifest jsonb NOT NULL,
    PRIMARY KEY(application_id,id)
);
CREATE TRIGGER immutable_snapshot BEFORE UPDATE ON execution_snapshot FOR EACH ROW EXECUTE FUNCTION immutable_catalog_row();
CREATE TABLE execution_snapshot_definition (
    application_id uuid NOT NULL, snapshot_id uuid NOT NULL, kind text NOT NULL, digest text NOT NULL,
    PRIMARY KEY(application_id,snapshot_id,kind,digest),
    FOREIGN KEY(application_id,snapshot_id) REFERENCES execution_snapshot(application_id,id) ON DELETE CASCADE,
    FOREIGN KEY(application_id,kind,digest) REFERENCES catalog_definition(application_id,kind,digest)
);
CREATE TABLE execution_snapshot_profile (
    application_id uuid NOT NULL, snapshot_id uuid NOT NULL, profile_id text NOT NULL, revision integer NOT NULL,
    PRIMARY KEY(application_id,snapshot_id,profile_id,revision),
    FOREIGN KEY(application_id,snapshot_id) REFERENCES execution_snapshot(application_id,id) ON DELETE CASCADE,
    FOREIGN KEY(profile_id,revision) REFERENCES profile_revision(profile_id,revision)
);
ALTER TABLE session ADD COLUMN agent_body jsonb, ADD COLUMN agent_identity jsonb;
ALTER TABLE workflow ADD COLUMN definition_identity jsonb, ADD COLUMN targets jsonb;
ALTER TABLE workflow_invocation ADD COLUMN target_identity jsonb;
ALTER TABLE session ADD COLUMN snapshot_id uuid,
    ADD CONSTRAINT session_snapshot FOREIGN KEY(application_id,snapshot_id)
    REFERENCES execution_snapshot(application_id,id) NOT VALID;
ALTER TABLE run ADD COLUMN snapshot_id uuid, ADD COLUMN execution_digest bytea,
    ADD CONSTRAINT run_snapshot FOREIGN KEY(application_id,snapshot_id)
    REFERENCES execution_snapshot(application_id,id) NOT VALID;
ALTER TABLE workflow ADD COLUMN snapshot_id uuid, ADD COLUMN execution_digest bytea,
    ADD CONSTRAINT workflow_snapshot FOREIGN KEY(application_id,snapshot_id)
    REFERENCES execution_snapshot(application_id,id) NOT VALID;
ALTER TABLE workflow_invocation ADD COLUMN snapshot_id uuid,
    ADD CONSTRAINT workflow_invocation_snapshot FOREIGN KEY(application_id,snapshot_id)
    REFERENCES execution_snapshot(application_id,id) NOT VALID;
