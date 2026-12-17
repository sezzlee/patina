-- Historical calls lack a recoverable step identity and prefix comparison.
ALTER TABLE operator_model_call
    ADD COLUMN generation_id text,
    ADD COLUMN context_compacted boolean,
    ADD COLUMN prior_length_sha256 text,
    ADD COLUMN tools_sha256 text,
    ADD COLUMN settings_sha256 text,
    ADD COLUMN grounded_prompts bigint;

ALTER TABLE run_tool_evidence
    ADD COLUMN model_call_id uuid,
    ADD COLUMN operation text,
    ADD COLUMN path_sha256 text;

-- A provider can retry a refused request within one authorized generation attempt.
ALTER TABLE operator_model_call ADD COLUMN transport_retries text[];
