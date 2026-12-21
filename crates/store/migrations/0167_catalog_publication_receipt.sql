-- catalog_version owns the publication key, request digest and publisher.
-- This evidence has the same lifetime and contains no execution identifiers.
CREATE TABLE catalog_publication_receipt (
    application_id uuid NOT NULL,
    id uuid NOT NULL DEFAULT uuidv7(),
    entry_id uuid NOT NULL,
    version integer NOT NULL,
    operation text NOT NULL,
    compiler_version integer,
    approved_definition_digest text NOT NULL CHECK (approved_definition_digest COLLATE "C" ~ '^sha256:[0-9a-f]{64}$'),
    mapping_digest text CHECK (mapping_digest COLLATE "C" ~ '^sha256:[0-9a-f]{64}$'),
    previous_version integer,
    rollback_source_version integer,
    published_at timestamptz NOT NULL,
    approved_by text NOT NULL CHECK (approved_by IN ('application','operator')),
    PRIMARY KEY (application_id,id),
    UNIQUE (application_id,entry_id,version),
    CHECK (previous_version IS NOT DISTINCT FROM nullif(version - 1, 0)),
    CHECK (
        (operation='rollback' AND rollback_source_version IS NOT NULL AND previous_version IS NOT NULL
         AND rollback_source_version < previous_version AND mapping_digest IS NULL AND compiler_version IS NULL)
        OR
        (operation='plan_publication' AND rollback_source_version IS NULL AND approved_by='application'
         AND mapping_digest IS NOT NULL AND compiler_version IS NOT NULL AND compiler_version > 0)
    )
);

ALTER TABLE catalog_publication_receipt
    ADD CONSTRAINT receipt_publication FOREIGN KEY (application_id,entry_id,version)
        REFERENCES catalog_version(application_id,entry_id,version) ON DELETE CASCADE NOT VALID,
    ADD CONSTRAINT receipt_previous FOREIGN KEY (application_id,entry_id,previous_version)
        REFERENCES catalog_version(application_id,entry_id,version) NOT VALID,
    ADD CONSTRAINT receipt_source FOREIGN KEY (application_id,entry_id,rollback_source_version)
        REFERENCES catalog_version(application_id,entry_id,version) NOT VALID;

CREATE TRIGGER immutable_publication_receipt BEFORE UPDATE ON catalog_publication_receipt
    FOR EACH ROW EXECUTE FUNCTION immutable_catalog_row();

CREATE FUNCTION retain_catalog_receipt() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF EXISTS (SELECT FROM catalog_version WHERE (application_id,entry_id,version) =
               (OLD.application_id,OLD.entry_id,OLD.version)) THEN
        RAISE EXCEPTION 'immutable catalog receipt' USING ERRCODE='check_violation';
    END IF;
    RETURN OLD;
END;
$$;
CREATE TRIGGER retain_publication_receipt BEFORE DELETE ON catalog_publication_receipt
    FOR EACH ROW EXECUTE FUNCTION retain_catalog_receipt();
