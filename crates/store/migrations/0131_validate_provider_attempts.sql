ALTER TABLE application VALIDATE CONSTRAINT service_rates;
ALTER TABLE execution_root VALIDATE CONSTRAINT pinned_service_rates;
ALTER TABLE execution_charge VALIDATE CONSTRAINT provider_charge_bounds;
