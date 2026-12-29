LOCK TABLE hybrid_v1.operations, hybrid_v1.live_history, memory_v1.receipt,
           hybrid_archive_v2.history, hybrid_archive_v2.receipts IN ACCESS EXCLUSIVE MODE;
DO $$
BEGIN
    IF EXISTS (
        SELECT FROM hybrid_archive_v2.receipts a
        LEFT JOIN memory_v1.receipt r USING(tenant,operation,subject)
        JOIN hybrid_v1.operations o USING(tenant,operation,subject)
        WHERE a.document IS DISTINCT FROM r.document OR
              (SELECT count(*) FROM hybrid_archive_v2.history h
               WHERE h.tenant=a.tenant AND h.operation=a.operation)<>o.revision+1
    ) THEN RAISE EXCEPTION 'inconsistent archive'; END IF;
END $$;
DROP VIEW hybrid_v1.history;
DROP FUNCTION hybrid_archive_v2.append_history();
INSERT INTO hybrid_v1.live_history SELECT * FROM hybrid_archive_v2.history;
ALTER TABLE hybrid_v1.live_history RENAME TO history;
DROP TABLE hybrid_archive_v2.history, hybrid_archive_v2.receipts;
DROP SCHEMA hybrid_archive_v2;
