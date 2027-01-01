ALTER TABLE provider_key
    ADD COLUMN base_url text,
    ADD COLUMN context_windows jsonb NOT NULL DEFAULT '{}'::jsonb,
    DROP CONSTRAINT provider_key_provider_check,
    ADD CONSTRAINT provider_key_provider_check
        CHECK (provider IN ('openai', 'anthropic', 'gemini', 'openai_compatible')),
    ADD CONSTRAINT provider_key_base_url_check
        CHECK ((provider = 'openai_compatible') = (base_url IS NOT NULL)),
    ADD CONSTRAINT provider_key_context_windows_check
        CHECK (jsonb_typeof(context_windows) = 'object');
