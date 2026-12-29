WITH changed AS (
    UPDATE hybrid_v1.operations
       SET revision=revision+1,phase=$4,document=$5,
           next_check=CASE WHEN $4::smallint=2 THEN clock_timestamp()
                           WHEN $4::smallint BETWEEN 3 AND 5 THEN clock_timestamp()+interval '1 second'
                           ELSE NULL END
     WHERE tenant=$1 AND operation=$2 AND revision=$3 AND document=$7 AND subject=$8 AND phase=$9
    RETURNING tenant,operation,revision,phase
)
INSERT INTO hybrid_v1.history(tenant,operation,revision,phase,event)
SELECT tenant,operation,revision,phase,$6 FROM changed
