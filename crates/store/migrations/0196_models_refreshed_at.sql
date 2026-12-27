ALTER TABLE provider_key ADD COLUMN models_refreshed_at timestamptz;
ALTER TABLE subscription_account ADD COLUMN models_refreshed_at timestamptz;
