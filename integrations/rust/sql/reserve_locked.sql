-- Only the winner of the receipt reservation can lock the target.
-- No row means duplicate. A missing preference needs a fresh statement snapshot.
-- A NULL target version leaves refusal and conflict handling to the caller.
WITH reserved AS (
    INSERT INTO memory_v1.receipt (tenant, operation, subject, document)
    VALUES ($1, $2, $3, $4)
    ON CONFLICT DO NOTHING
    RETURNING tenant, subject
), locked AS MATERIALIZED (
    SELECT p.version FROM memory_v1.preference p
    JOIN reserved r USING (tenant, subject)
    FOR UPDATE OF p
), applied AS (
    UPDATE memory_v1.preference p SET language=$5, version=$6
    FROM locked l
    WHERE p.tenant=$1 AND p.subject=$3
      AND p.version=l.version AND l.version=$6::bigint-1
    RETURNING p.version
)
SELECT (SELECT version FROM locked), (SELECT version FROM applied) FROM reserved
