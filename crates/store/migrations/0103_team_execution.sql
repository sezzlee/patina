-- Same-event AFTER triggers run alphabetically. Propagate the pause after
-- record_team_outcome but before release_abandoned_delegation and settlement.
-- Shared order: parked lead, root turn, job clock, tenant budget, root credit.
ALTER TRIGGER team_input_pause ON run RENAME TO record_team_pause;

-- Keep a path's version even while the file is absent. Count writes from
-- both the API and workspace exports, including those from older processes.
CREATE TABLE session_file_revision (
    application_id uuid NOT NULL,
    session_id uuid NOT NULL,
    path text NOT NULL,
    revision bigint NOT NULL,
    PRIMARY KEY (application_id, session_id, path),
    FOREIGN KEY (application_id, session_id) REFERENCES session(application_id, id) ON DELETE CASCADE
);
CREATE FUNCTION bump_session_file_revision() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    file session_file := coalesce(NEW, OLD);
BEGIN
    INSERT INTO session_file_revision (application_id, session_id, path, revision)
    SELECT application_id, id, file.path, 1 FROM session
    WHERE (application_id, id) = (file.application_id, file.session_id)
    ON CONFLICT (application_id, session_id, path) DO UPDATE
        SET revision = session_file_revision.revision + 1;
    RETURN NULL;
END;
$$;
CREATE TRIGGER bump_session_file_revision AFTER INSERT OR UPDATE OR DELETE ON session_file
FOR EACH ROW EXECUTE FUNCTION bump_session_file_revision();

-- Deliberately independent of retention. A PUT may land even after its
-- session has gone. Publication removes the intent in the metadata commit.
CREATE TABLE session_file_upload (
    application_id uuid NOT NULL,
    session_id uuid NOT NULL,
    object_key text NOT NULL,
    check_at timestamptz NOT NULL DEFAULT (now() + interval '1 hour'),
    abandoned boolean NOT NULL DEFAULT false,
    PRIMARY KEY (application_id, session_id, object_key)
);
CREATE INDEX session_file_upload_due ON session_file_upload(check_at);
