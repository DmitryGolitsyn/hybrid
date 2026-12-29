CREATE SCHEMA IF NOT EXISTS hybrid_agent_v1;
CREATE TABLE IF NOT EXISTS hybrid_agent_v1.runs (
    id text PRIMARY KEY,
    budget bigint NOT NULL CHECK(budget > 0),
    remaining bigint NOT NULL CHECK(remaining BETWEEN 0 AND budget)
);
CREATE TABLE IF NOT EXISTS hybrid_agent_v1.steps (
    run_id text NOT NULL REFERENCES hybrid_agent_v1.runs(id),
    step_id text NOT NULL,
    request bytea NOT NULL,
    cost bigint NOT NULL CHECK(cost > 0),
    result bytea,
    receipt text,
    created_at timestamptz NOT NULL DEFAULT now(),
    completed_at timestamptz,
    PRIMARY KEY (run_id, step_id)
);
CREATE UNIQUE INDEX IF NOT EXISTS one_pending_per_run
    ON hybrid_agent_v1.steps(run_id) WHERE result IS NULL;
