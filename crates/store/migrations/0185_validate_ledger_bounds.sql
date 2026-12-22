ALTER TABLE execution_root VALIDATE CONSTRAINT legacy_funding;
ALTER TABLE execution_charge
    VALIDATE CONSTRAINT dispatch_fence_bounds,
    VALIDATE CONSTRAINT overshoot_paid_bounds;
