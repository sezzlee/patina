CREATE TABLE catalog_entry (
    application_id uuid NOT NULL REFERENCES application(id) ON DELETE CASCADE,
    id uuid DEFAULT uuidv7(),
    kind text NOT NULL CHECK(kind IN ('agent','workflow')),
    name text NOT NULL,
    display_name text NOT NULL,
    latest_version integer NOT NULL DEFAULT 0,
    created_at timestamptz NOT NULL DEFAULT now(),
    archived_at timestamptz,
    archived_by text,
    PRIMARY KEY(application_id,id),
    UNIQUE(application_id,id,kind),
    UNIQUE(application_id,kind,name)
);
CREATE TABLE catalog_definition (
    application_id uuid NOT NULL REFERENCES application(id) ON DELETE CASCADE,
    kind text NOT NULL CHECK(kind IN ('agent','workflow')),
    format_version integer NOT NULL,
    digest text NOT NULL,
    body jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY(application_id,kind,digest)
);
CREATE TABLE catalog_version (
    application_id uuid NOT NULL,
    entry_id uuid NOT NULL,
    kind text NOT NULL,
    version integer NOT NULL CHECK(version > 0),
    definition_digest text NOT NULL,
    published_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    published_by text NOT NULL,
    publication_key text NOT NULL,
    request_digest text NOT NULL,
    PRIMARY KEY(application_id,entry_id,version),
    UNIQUE(application_id,publication_key),
    FOREIGN KEY(application_id,entry_id,kind) REFERENCES catalog_entry(application_id,id,kind) ON DELETE CASCADE,
    FOREIGN KEY(application_id,kind,definition_digest) REFERENCES catalog_definition(application_id,kind,digest)
);
CREATE FUNCTION immutable_catalog_row() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'immutable catalog record';
END;
$$;
CREATE TRIGGER immutable_version BEFORE UPDATE ON catalog_version FOR EACH ROW EXECUTE FUNCTION immutable_catalog_row();
CREATE TRIGGER immutable_definition BEFORE UPDATE ON catalog_definition FOR EACH ROW EXECUTE FUNCTION immutable_catalog_row();
ALTER TABLE application ADD COLUMN catalog_management boolean NOT NULL DEFAULT false;
