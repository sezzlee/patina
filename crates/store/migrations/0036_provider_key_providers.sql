ALTER TABLE provider_key
    DROP CONSTRAINT provider_key_provider_check,
    ADD CONSTRAINT provider_key_provider_check CHECK (provider IN ('openai', 'anthropic', 'gemini'));
