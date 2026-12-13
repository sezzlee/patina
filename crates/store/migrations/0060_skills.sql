-- Agent Skills packages (phase 5.6). A skill without an application is the operator's shared
-- skill; an application sees its own skills and the shared ones enabled for it.
CREATE TABLE skill (
    id uuid PRIMARY KEY DEFAULT uuidv7(),
    application_id uuid REFERENCES application(id) ON DELETE CASCADE,
    name text NOT NULL CHECK (char_length(name) <= 64 AND name ~ '^[a-z0-9]+(-[a-z0-9]+)*$'),
    default_version integer CHECK (default_version > 0),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE NULLS NOT DISTINCT (application_id, name)
);

-- Versions are immutable; an upload whose content digest already exists returns that version.
CREATE TABLE skill_version (
    skill_id uuid NOT NULL REFERENCES skill(id) ON DELETE CASCADE,
    version integer NOT NULL CHECK (version > 0),
    sha256 bytea NOT NULL CHECK (octet_length(sha256) = 32),
    description text NOT NULL CHECK (char_length(description) BETWEEN 1 AND 1024),
    manifest jsonb NOT NULL CHECK (jsonb_typeof(manifest) = 'object'),
    source jsonb NOT NULL CHECK (jsonb_typeof(source) = 'object'),
    size_bytes integer NOT NULL CHECK (size_bytes >= 0),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (skill_id, version),
    UNIQUE (skill_id, sha256)
);

-- The default version is what runs pin; NULL keeps the skill out of every catalog.
ALTER TABLE skill ADD FOREIGN KEY (id, default_version) REFERENCES skill_version (skill_id, version);

-- Files are stored once per content digest under the skill's object prefix.
CREATE TABLE skill_file (
    skill_id uuid NOT NULL,
    version integer NOT NULL,
    path text NOT NULL CHECK (octet_length(path) BETWEEN 1 AND 255),
    sha256 bytea NOT NULL CHECK (octet_length(sha256) = 32),
    size_bytes integer NOT NULL CHECK (size_bytes >= 0),
    PRIMARY KEY (skill_id, version, path),
    FOREIGN KEY (skill_id, version) REFERENCES skill_version (skill_id, version) ON DELETE CASCADE
);

-- Shared skills the operator has enabled for an application.
CREATE TABLE application_skill (
    application_id uuid NOT NULL REFERENCES application(id) ON DELETE CASCADE,
    skill_id uuid NOT NULL REFERENCES skill(id) ON DELETE CASCADE,
    PRIMARY KEY (application_id, skill_id)
);

CREATE INDEX application_skill_skill_idx ON application_skill (skill_id);

-- The versions a run may load, pinned when the run is accepted.
CREATE TABLE run_skill (
    application_id uuid NOT NULL,
    run_id uuid NOT NULL,
    skill_id uuid NOT NULL,
    version integer NOT NULL,
    name text NOT NULL,
    PRIMARY KEY (application_id, run_id, skill_id),
    UNIQUE (application_id, run_id, name),
    FOREIGN KEY (application_id, run_id) REFERENCES run(application_id, id) ON DELETE CASCADE,
    FOREIGN KEY (skill_id, version) REFERENCES skill_version (skill_id, version) ON DELETE CASCADE
);

CREATE INDEX run_skill_version_idx ON run_skill (skill_id, version);
