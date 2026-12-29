-- Optional workflow metadata. Existing independent commands have no dependency.
CREATE TABLE IF NOT EXISTS hybrid_v1.predecessor(
    tenant text NOT NULL, operation text NOT NULL, previous text NOT NULL,
    PRIMARY KEY (tenant,operation),
    FOREIGN KEY (tenant,operation) REFERENCES hybrid_v1.operations,
    FOREIGN KEY (tenant,previous) REFERENCES hybrid_v1.operations,
    CHECK (operation<>previous)
);
CREATE OR REPLACE FUNCTION hybrid_v1.guard_dependency() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF EXISTS (
        SELECT FROM hybrid_v1.predecessor d
        JOIN hybrid_v1.operations p ON (p.tenant,p.operation)=(d.tenant,d.previous)
        WHERE (d.tenant,d.operation)=(NEW.tenant,NEW.operation)
        AND (p.subject<>NEW.subject OR p.phase<>6 OR
            (convert_from(p.document,'UTF8')::jsonb#>>'{Receipt,Version}') IS DISTINCT FROM
            (convert_from(NEW.document,'UTF8')::jsonb#>>'{Command,Expected}'))
    ) THEN RAISE EXCEPTION 'dependent operation blocked' USING ERRCODE='HF001'; END IF;
    RETURN NEW;
END $$;
CREATE OR REPLACE TRIGGER check_predecessor BEFORE UPDATE OF phase ON hybrid_v1.operations
    FOR EACH ROW WHEN (NEW.phase=3 AND OLD.phase=2) EXECUTE FUNCTION hybrid_v1.guard_dependency();
CREATE TABLE IF NOT EXISTS memory_v1.review_log(
    tenant text NOT NULL, operation text NOT NULL, reviewer text NOT NULL, ticket text NOT NULL,
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY(tenant,operation),
    FOREIGN KEY(tenant,operation) REFERENCES memory_v1.receipt
);
