ALTER TABLE provider_limit_scope ADD COLUMN subscription_window_until timestamptz;

UPDATE provider_limit_scope AS lim
SET subscription_window_until = lim.cooldown_until
FROM provider_credential_limit AS mapping
WHERE mapping.scope_id = lim.id AND mapping.subscription_account_id IS NOT NULL
  AND lim.cooldown_reason = 'subscription_window';

-- Shared legacy window cooldowns cannot be attributed to a particular subscription.
UPDATE provider_limit_scope
SET cooldown_until = NULL, cooldown_reason = NULL
WHERE cooldown_reason = 'subscription_window';
