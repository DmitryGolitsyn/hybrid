-- Optional model budget. Provision credit from an independent administrative role.
CREATE TABLE IF NOT EXISTS hybrid_v1.model_credit (
    tenant text NOT NULL,
    subject text NOT NULL,
    available bigint NOT NULL CHECK (available >= 0),
    PRIMARY KEY (tenant, subject)
);
CREATE TABLE IF NOT EXISTS hybrid_v1.model_hold (
    tenant text NOT NULL,
    subject text NOT NULL,
    operation text NOT NULL,
    ceiling bigint NOT NULL CHECK (ceiling > 0),
    charged bigint CHECK (charged BETWEEN 0 AND ceiling),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (tenant, operation),
    FOREIGN KEY (tenant, subject) REFERENCES hybrid_v1.model_credit
);
