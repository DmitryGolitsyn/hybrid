CREATE SCHEMA IF NOT EXISTS memory_v1;
CREATE TABLE IF NOT EXISTS memory_v1.preference(
    tenant text NOT NULL,subject text NOT NULL,language text,
    version bigint NOT NULL CHECK(version>=0),
    PRIMARY KEY(tenant,subject));
CREATE TABLE IF NOT EXISTS memory_v1.receipt(
    tenant text NOT NULL,operation text NOT NULL,subject text NOT NULL,
    document bytea NOT NULL,PRIMARY KEY(tenant,operation));
