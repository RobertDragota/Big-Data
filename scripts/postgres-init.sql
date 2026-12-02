CREATE TABLE IF NOT EXISTS rule_thresholds (
    rule_name TEXT PRIMARY KEY,
    enabled BOOLEAN NOT NULL DEFAULT TRUE,
    parameters JSONB NOT NULL
);

INSERT INTO rule_thresholds (rule_name, enabled, parameters)
VALUES ('edit_burst', TRUE, '{"floor": 5, "baseline_multiplier": 4}')
ON CONFLICT (rule_name) DO NOTHING;

CREATE TABLE IF NOT EXISTS page_summary (
    title TEXT PRIMARY KEY,
    usual_hourly_edits DOUBLE PRECISION NOT NULL,
    p95_hourly_edits DOUBLE PRECISION NOT NULL,
    hours_observed BIGINT NOT NULL,
    refreshed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS page_hourly (
    title TEXT NOT NULL,
    hour TIMESTAMPTZ NOT NULL,
    edit_count BIGINT NOT NULL,
    PRIMARY KEY (title, hour)
);

CREATE TABLE IF NOT EXISTS alerts (
    alert_key TEXT PRIMARY KEY,
    title TEXT NOT NULL,
    window_start TIMESTAMPTZ NOT NULL,
    edit_count BIGINT NOT NULL,
    threshold BIGINT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
