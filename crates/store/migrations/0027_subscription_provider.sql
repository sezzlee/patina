-- Make subscription accounts provider-agnostic while keeping existing rows on ChatGPT.
-- The default stays so an API from before this migration, still serving while it is
-- replaced, creates the ChatGPT accounts it knows. Workers from before it must be stopped
-- first: they read and write the renamed columns.

ALTER TABLE subscription_account
    ADD COLUMN provider text NOT NULL DEFAULT 'chatgpt',
    ADD CONSTRAINT subscription_account_provider_known
        CHECK (provider IN ('chatgpt', 'antigravity', 'claude'));

ALTER TABLE subscription_account
    RENAME COLUMN chatgpt_account_id TO provider_account_id;

ALTER TABLE subscription_account
    RENAME COLUMN login_verification_url TO login_url;
