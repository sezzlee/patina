ALTER TABLE run
    ADD COLUMN feature text,
    ADD COLUMN tags jsonb,
    ADD COLUMN retention text,
    ADD COLUMN reasoning_effort text,
    ADD COLUMN tool_overrides jsonb,
    ADD COLUMN failure_reason text,
    ADD COLUMN retention_delivery_until timestamptz,
    ADD COLUMN delivery_result jsonb,
    ADD COLUMN delivery_failure_message text;

ALTER TABLE run ADD CONSTRAINT run_retention_check CHECK (retention = 'none') NOT VALID;

ALTER TABLE operator_model_call
    ADD COLUMN feature text,
    ADD COLUMN tags jsonb;

CREATE FUNCTION redact_unretained_result(result jsonb) RETURNS jsonb
LANGUAGE sql IMMUTABLE STRICT AS $$
    SELECT CASE WHEN result->>'text' = ''
                     AND jsonb_typeof(result#>'{redacted,textBytes}') = 'number'
                     AND jsonb_typeof(result#>'{redacted,citationCount}') = 'number'
                     AND jsonb_array_length(COALESCE(result->'citations', '[]'::jsonb)) = 0
                THEN jsonb_build_object('kind', 'text', 'text', '', 'redacted', jsonb_build_object(
                    'textBytes', result#>'{redacted,textBytes}',
                    'citationCount', result#>'{redacted,citationCount}'))
           ELSE jsonb_build_object(
        'kind', 'text', 'text', '',
        'redacted', jsonb_build_object(
            'textBytes', COALESCE(octet_length(result->>'text'), 0),
            'citationCount', jsonb_array_length(COALESCE(result->'citations', '[]'::jsonb))
        )
    ) END
$$;

CREATE FUNCTION guard_unretained_run_result() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    NEW.result := redact_unretained_result(NEW.result);
    IF NEW.failure_message IS NOT NULL THEN
        NEW.failure_message := '';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER run_guard_unretained_result
BEFORE INSERT OR UPDATE OF retention, result, failure_message ON run
FOR EACH ROW WHEN (NEW.retention = 'none')
EXECUTE FUNCTION guard_unretained_run_result();

CREATE FUNCTION redact_unretained_event(event_type text, payload jsonb) RETURNS jsonb
LANGUAGE sql IMMUTABLE STRICT AS $$
    SELECT CASE event_type
        WHEN 'text.delta' THEN jsonb_build_object('partId', payload->'partId', 'delta', '')
        WHEN 'citation' THEN jsonb_build_object('partId', payload->'partId', 'sourceId', payload->'sourceId', 'url', '')
        WHEN 'tool.requested' THEN jsonb_build_object(
            'toolCallId', payload->'toolCallId', 'name', payload->'name', 'input', '{}'::jsonb)
        WHEN 'tool.completed' THEN payload - 'output'
        WHEN 'mcp.progress' THEN payload - 'message'
        WHEN 'run.succeeded' THEN jsonb_strip_nulls(jsonb_build_object(
            'result', redact_unretained_result(payload->'result'), 'contextTrimmed', payload->'contextTrimmed'))
        WHEN 'run.failed' THEN jsonb_set(payload, '{failure,message}', '""'::jsonb)
        ELSE payload
    END
$$;

CREATE FUNCTION guard_unretained_event() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF EXISTS (SELECT FROM run WHERE (application_id, id) = (NEW.application_id, NEW.run_id)
                AND retention = 'none') THEN
        NEW.payload := redact_unretained_event(NEW.type, NEW.payload);
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER run_event_guard_unretained BEFORE INSERT OR UPDATE OF payload ON run_event
FOR EACH ROW WHEN (NEW.type IN ('text.delta', 'citation', 'tool.requested', 'tool.completed', 'mcp.progress',
                               'run.succeeded', 'run.failed'))
EXECUTE FUNCTION guard_unretained_event();

CREATE FUNCTION scrub_unretained_run_input() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    NEW.input := jsonb_build_object(
        'kind', NEW.input->'kind',
        'textBytes', COALESCE(octet_length(NEW.input->>'text'), 0),
        'imageCount', jsonb_array_length(COALESCE(NEW.input->'images', '[]'::jsonb)),
        'images', (
            SELECT COALESCE(jsonb_agg(jsonb_strip_nulls(jsonb_build_object(
                'mediaType', image->'mediaType',
                'bytes', length(image->>'data') / 4 * 3
                    - (length(image->>'data') - length(rtrim(image->>'data', '=')))
            )) ORDER BY ordinal), '[]'::jsonb)
            FROM jsonb_array_elements(COALESCE(NEW.input->'images', '[]'::jsonb))
                WITH ORDINALITY AS images(image, ordinal)
        )
    );
    NEW.instructions := NULL;
    IF NEW.output_schema IS NOT NULL THEN
        NEW.output_schema := jsonb_build_object(
            'redacted', true, 'jsonBytes', octet_length(NEW.output_schema::text));
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER run_scrub_unretained_input
BEFORE UPDATE OF status ON run
FOR EACH ROW
WHEN (NEW.retention = 'none' AND NEW.status IN ('succeeded', 'failed', 'cancelled', 'needs_attention')
      AND OLD.status NOT IN ('succeeded', 'failed', 'cancelled', 'needs_attention'))
EXECUTE FUNCTION scrub_unretained_run_input();
