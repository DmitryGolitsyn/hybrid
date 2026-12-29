WITH proposed AS (
    INSERT INTO hybrid_v1.operations(tenant,operation,subject,revision,phase,document)
    VALUES($1,$2,$3,0,1,$4) ON CONFLICT (tenant,operation) DO NOTHING
    RETURNING tenant,operation,revision,phase
)
INSERT INTO hybrid_v1.history(tenant,operation,revision,phase,event)
SELECT tenant,operation,revision,phase,0 FROM proposed
