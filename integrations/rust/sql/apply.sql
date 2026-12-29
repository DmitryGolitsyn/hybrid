WITH applied AS (
    UPDATE memory_v1.preference SET language=$3,version=$4
    WHERE tenant=$1 AND subject=$2 AND version=$4::bigint-1
    RETURNING tenant, subject
)
UPDATE memory_v1.receipt r SET document=$6 FROM applied
WHERE r.tenant=applied.tenant AND r.subject=applied.subject AND r.operation=$5
