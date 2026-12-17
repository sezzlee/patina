ALTER TABLE application
    ADD COLUMN service_input_token_rate bigint,
    ADD COLUMN service_output_token_rate bigint,
    ADD CONSTRAINT service_rates CHECK (
        service_input_token_rate BETWEEN 0 AND 1000000000000
        AND service_output_token_rate BETWEEN 0 AND 1000000000000
    ) NOT VALID;

ALTER TABLE execution_root
    ADD COLUMN service_input_token_rate bigint,
    ADD COLUMN service_output_token_rate bigint,
    ADD CONSTRAINT pinned_service_rates CHECK (
        service_input_token_rate BETWEEN 0 AND 1000000000000
        AND service_output_token_rate BETWEEN 0 AND 1000000000000
        AND (funding_kind='service' OR
             (service_input_token_rate IS NULL AND service_output_token_rate IS NULL))
    ) NOT VALID;

CREATE FUNCTION protect_service_rates() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF (NEW.service_input_token_rate,NEW.service_output_token_rate)
       IS DISTINCT FROM (OLD.service_input_token_rate,OLD.service_output_token_rate) THEN
        RAISE EXCEPTION 'immutable service rates' USING ERRCODE = 'check_violation';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER protect_service_rates BEFORE UPDATE OF service_input_token_rate,service_output_token_rate
    ON execution_root FOR EACH ROW EXECUTE FUNCTION protect_service_rates();

-- A decision precedes its first charge and can survive several provider sends.
CREATE TABLE execution_decision (
    application_id uuid NOT NULL,
    root_id uuid NOT NULL,
    node_id uuid NOT NULL,
    id uuid NOT NULL DEFAULT uuidv7(),
    generation_id bytea NOT NULL,
    purpose text NOT NULL,
    request bytea NOT NULL,
    request_digest bytea NOT NULL,
    response bytea,
    PRIMARY KEY (application_id,root_id,node_id,id),
    UNIQUE (application_id,root_id,node_id,generation_id,purpose),
    FOREIGN KEY (application_id,root_id,node_id) REFERENCES execution_node
);

ALTER TABLE execution_charge
    ADD COLUMN dispatch_fence integer,
    ADD COLUMN search_credits_per_usd numeric,
    ADD CONSTRAINT provider_charge_bounds CHECK (
        dispatch_fence >= 0 AND search_credits_per_usd >= 0
    ) NOT VALID;
