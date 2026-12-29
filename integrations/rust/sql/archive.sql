-- Retain the authoritative receipt and the operation key indefinitely.
WITH eligible AS MATERIALIZED (
    SELECT o.tenant,o.operation,o.subject,r.document
    FROM hybrid_v1.operations o
    JOIN memory_v1.receipt r USING(tenant,operation,subject)
    JOIN hybrid_v1.live_history h USING(tenant,operation,revision,phase)
    WHERE o.phase IN (6,7,8) AND o.next_check IS NULL
      AND h.recorded_at <= statement_timestamp() - $1::bigint * interval '1 second'
      AND convert_from(o.document,'UTF8')::jsonb->'Receipt'=convert_from(r.document,'UTF8')::jsonb
      AND (SELECT count(*) FROM hybrid_v1.live_history l
           WHERE l.tenant=o.tenant AND l.operation=o.operation)=o.revision+1
    ORDER BY h.recorded_at,o.tenant,o.operation LIMIT $2
    FOR UPDATE OF o,r SKIP LOCKED
), copied AS (
    INSERT INTO hybrid_archive_v2.receipts(tenant,operation,subject,document)
    SELECT tenant,operation,subject,document FROM eligible
    RETURNING tenant,operation
), moved AS (
    DELETE FROM hybrid_v1.live_history h USING copied c
    WHERE h.tenant=c.tenant AND h.operation=c.operation RETURNING h.*
), saved AS (
    INSERT INTO hybrid_archive_v2.history SELECT * FROM moved RETURNING revision
)
SELECT count(*) FROM copied
