CREATE SCHEMA IF NOT EXISTS hybrid_v1;
CREATE TABLE IF NOT EXISTS hybrid_v1.operations (
    tenant text NOT NULL, operation text NOT NULL, subject text NOT NULL,
    revision bigint NOT NULL CHECK (revision >= 0),
    phase smallint NOT NULL CHECK (phase BETWEEN 1 AND 9),
    document bytea NOT NULL,
    next_check timestamptz,
    PRIMARY KEY (tenant, operation),
    CHECK ((phase BETWEEN 2 AND 5) = (next_check IS NOT NULL))
);
CREATE INDEX IF NOT EXISTS due_operations
    ON hybrid_v1.operations(tenant,subject,next_check,operation)
    WHERE next_check IS NOT NULL;
CREATE TABLE IF NOT EXISTS hybrid_v1.history (
    tenant text NOT NULL, operation text NOT NULL, revision bigint NOT NULL,
    phase smallint NOT NULL, event smallint NOT NULL,
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (tenant,operation,revision),
    FOREIGN KEY (tenant,operation) REFERENCES hybrid_v1.operations
);
