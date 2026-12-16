CREATE TABLE run_metrics (
    application_id uuid NOT NULL,
    run_id uuid NOT NULL,
    profile_id text NOT NULL,
    profile_revision integer NOT NULL,
    model text,
    provider text,
    subscription boolean NOT NULL,
    baseline jsonb NOT NULL DEFAULT '{}',
    active_since timestamptz NOT NULL DEFAULT statement_timestamp(),
    paused_at timestamptz,
    step bigint NOT NULL DEFAULT 1 CHECK (step > 0),
    rate_limits integer NOT NULL DEFAULT 0,
    succeeded_at timestamptz,
    cost_microusd bigint,
    credits bigint,
    PRIMARY KEY (application_id, run_id),
    FOREIGN KEY (application_id, run_id) REFERENCES run (application_id, id) ON DELETE CASCADE
);

CREATE INDEX run_metrics_peers ON run_metrics (application_id, profile_id, succeeded_at DESC, run_id DESC)
    WHERE succeeded_at IS NOT NULL;

CREATE TABLE run_anomaly (
    application_id uuid NOT NULL,
    run_id uuid NOT NULL,
    kind text NOT NULL CHECK (kind IN ('unchanged_round', 'repeated_request', 'retry_storm',
                                      'cost_outlier', 'duration_outlier', 'budget_burn_rate')),
    action text NOT NULL CHECK (action IN ('report', 'warn', 'stop')),
    first_seq integer NOT NULL CHECK (first_seq > 0),
    count bigint NOT NULL DEFAULT 1 CHECK (count > 0),
    last_step bigint NOT NULL CHECK (last_step > 0),
    PRIMARY KEY (application_id, run_id, kind, action),
    FOREIGN KEY (application_id, run_id) REFERENCES run (application_id, id) ON DELETE CASCADE
);
