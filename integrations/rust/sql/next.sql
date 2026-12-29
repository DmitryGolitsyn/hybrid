WITH due AS (
    SELECT tenant,operation FROM hybrid_v1.operations
    WHERE tenant=$1 AND subject=$2 AND next_check<=statement_timestamp()
    ORDER BY next_check,operation LIMIT 1 FOR UPDATE SKIP LOCKED
)
UPDATE hybrid_v1.operations o SET next_check=clock_timestamp()+interval '1 second'
FROM due WHERE o.tenant=due.tenant AND o.operation=due.operation RETURNING o.operation
