-- What an external MCP server asks a run's end user in the middle of a tool call (phase
-- 5.4d-2). The request and the answer are sealed to their input and cleared once the worker
-- has used them or the run can no longer execute.
CREATE TABLE run_mcp_input (
    application_id uuid NOT NULL,
    run_id uuid NOT NULL,
    fence integer NOT NULL,
    id uuid NOT NULL,
    tool_call_id uuid NOT NULL,
    server_id uuid NOT NULL,
    round smallint NOT NULL CHECK (round BETWEEN 1 AND 8),
    request_key text NOT NULL CHECK (octet_length(request_key) BETWEEN 1 AND 128),
    kind text NOT NULL CHECK (kind IN ('form', 'url')),
    sealed_request text CHECK (sealed_request ~ '^v1\.'),
    sealed_answer text CHECK (sealed_answer ~ '^v1\.'),
    decision text CHECK (decision IN ('accept', 'decline', 'cancel', 'expired')),
    expires_at timestamptz NOT NULL,
    decided_at timestamptz,
    used_at timestamptz,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (application_id, id),
    UNIQUE (application_id, run_id, tool_call_id, round, request_key),
    FOREIGN KEY (application_id, run_id) REFERENCES run (application_id, id) ON DELETE CASCADE,
    CHECK ((decision IS NULL) = (decided_at IS NULL)),
    CHECK (sealed_answer IS NULL OR (decision = 'accept' AND kind = 'form')),
    CHECK (used_at IS NULL OR (decision IS NOT NULL AND sealed_request IS NULL
                               AND sealed_answer IS NULL))
);

CREATE INDEX run_mcp_input_sealed ON run_mcp_input (application_id, run_id)
    WHERE sealed_request IS NOT NULL OR sealed_answer IS NOT NULL;

CREATE FUNCTION clear_run_mcp_inputs() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    UPDATE run_mcp_input
       SET sealed_request = NULL, sealed_answer = NULL
     WHERE (application_id, run_id) = (NEW.application_id, NEW.id)
       AND (sealed_request IS NOT NULL OR sealed_answer IS NOT NULL);
    RETURN NULL;
END;
$$;

CREATE TRIGGER run_clear_mcp_inputs
AFTER UPDATE OF status ON run
FOR EACH ROW
WHEN (NEW.status NOT IN ('queued', 'running', 'waiting_approval', 'recovering')
      AND OLD.status IS DISTINCT FROM NEW.status)
EXECUTE FUNCTION clear_run_mcp_inputs();
