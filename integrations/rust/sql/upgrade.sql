-- Exclusive migration window. Keep v1 reads and inserts available through a view.
CREATE SCHEMA hybrid_archive_v2;
ALTER TABLE hybrid_v1.history RENAME TO live_history;
CREATE TABLE hybrid_archive_v2.history (
    LIKE hybrid_v1.live_history INCLUDING ALL,
    FOREIGN KEY(tenant,operation) REFERENCES hybrid_v1.operations
);
CREATE TABLE hybrid_archive_v2.receipts (
    tenant text NOT NULL, operation text NOT NULL, subject text NOT NULL,
    document bytea NOT NULL, archived_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (tenant,operation),
    FOREIGN KEY(tenant,operation) REFERENCES hybrid_v1.operations,
    FOREIGN KEY(tenant,operation) REFERENCES memory_v1.receipt
);
CREATE VIEW hybrid_v1.history AS
    SELECT * FROM hybrid_v1.live_history
    UNION ALL SELECT * FROM hybrid_archive_v2.history;
CREATE FUNCTION hybrid_archive_v2.append_history() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF EXISTS (SELECT FROM hybrid_archive_v2.receipts
               WHERE tenant=NEW.tenant AND operation=NEW.operation) THEN
        RAISE EXCEPTION 'archived operation is immutable';
    END IF;
    INSERT INTO hybrid_v1.live_history(tenant,operation,revision,phase,event,recorded_at)
        VALUES(NEW.tenant,NEW.operation,NEW.revision,NEW.phase,NEW.event,
               coalesce(NEW.recorded_at,clock_timestamp()));
    RETURN NEW;
END $$;
CREATE TRIGGER append_history INSTEAD OF INSERT ON hybrid_v1.history
    FOR EACH ROW EXECUTE FUNCTION hybrid_archive_v2.append_history();
