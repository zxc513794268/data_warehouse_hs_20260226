SELECT 
 id,
    log_id,
    apply_id,
    member_id,
    hs_no,
    source,
    operator,
    operator_id,
    code,
    collection_code,
    reason_type,
    reason_code,
    reason_desc,
    created_by,
    created_time 
 FROM  hs_kh.account_apply_reject
 WHERE  created_time >= CONCAT('{{ ds }}', ' 00:00:00')
  AND  \$CONDITIONS 