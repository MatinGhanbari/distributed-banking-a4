CREATE TABLE IF NOT EXISTS processed_events (
    consumer_group text NOT NULL,
    event_id uuid NOT NULL,
    fingerprint char(64) NOT NULL,
    account_id text NOT NULL,
    event_type text NOT NULL,
    amount bigint NOT NULL,
    occurred_at timestamptz NOT NULL,
    topic text NOT NULL,
    partition_id integer NOT NULL,
    offset_id bigint NOT NULL,
    pod text NOT NULL,
    processed_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (consumer_group, event_id)
);
CREATE TABLE IF NOT EXISTS analytics_totals (
    account_id text PRIMARY KEY,
    balance_delta numeric NOT NULL DEFAULT 0,
    event_count bigint NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS fraud_results (
    event_id uuid PRIMARY KEY,
    account_id text NOT NULL,
    amount bigint NOT NULL,
    flagged boolean NOT NULL
);
