-- NULL selects the existing static policy. An empty object selects per-user
-- discovery with no permissions. Switch only after rotating the registration.
ALTER TABLE mcp_server_policy ADD COLUMN user_catalog_rules jsonb;

CREATE FUNCTION guard_gateway_catalog_mode() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF (NEW.user_catalog_rules IS NULL) <> (OLD.user_catalog_rules IS NULL) THEN
        IF NEW.registration_generation <= OLD.registration_generation OR NOT EXISTS (
            SELECT FROM application WHERE id = NEW.application_id
                AND gateway_registration_generation = NEW.registration_generation
        ) THEN
            RAISE EXCEPTION 'Changing catalog mode requires a new gateway registration';
        END IF;
        DELETE FROM mcp_tool_policy WHERE application_id = NEW.application_id;
        NEW.discovery_revision := OLD.discovery_revision + 1;
        NEW.discovery_state := 'pending';
    ELSIF NEW.registration_generation <> OLD.registration_generation
          AND OLD.user_catalog_rules IS NOT NULL THEN
        NEW.user_catalog_rules := '{}';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER gateway_catalog_mode BEFORE UPDATE OF user_catalog_rules, registration_generation ON mcp_server_policy
    FOR EACH ROW EXECUTE FUNCTION guard_gateway_catalog_mode();

CREATE FUNCTION require_static_gateway_policy() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    PERFORM FROM mcp_server_policy WHERE application_id = NEW.application_id
        AND user_catalog_rules IS NULL FOR SHARE;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'Static definitions require a static gateway policy'
            USING ERRCODE='check_violation', CONSTRAINT='require_static_gateway_policy';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER require_static_gateway_policy BEFORE INSERT OR UPDATE ON mcp_tool_policy
    FOR EACH ROW EXECUTE FUNCTION require_static_gateway_policy();

-- Keep the exact canonical UTF-8 text. A pin has the same lifetime as its run.
CREATE TABLE run_user_gateway_catalog (
    application_id uuid NOT NULL,
    run_id uuid NOT NULL,
    registration_generation bigint NOT NULL CHECK (registration_generation > 0),
    tenant_id text NOT NULL,
    actor_id text NOT NULL,
    session_id uuid NOT NULL,
    digest text NOT NULL,
    catalog text NOT NULL CHECK (octet_length(catalog) <= 524288),
    CHECK (digest = encode(sha256(convert_to(catalog, 'UTF8')), 'hex')),
    PRIMARY KEY (application_id, run_id),
    FOREIGN KEY (application_id, run_id) REFERENCES run(application_id, id) ON DELETE CASCADE
);

CREATE FUNCTION immutable_user_gateway_catalog() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'The admitted gateway catalog is immutable';
END;
$$;

CREATE TRIGGER immutable_user_gateway_catalog BEFORE UPDATE ON run_user_gateway_catalog
    FOR EACH ROW EXECUTE FUNCTION immutable_user_gateway_catalog();
