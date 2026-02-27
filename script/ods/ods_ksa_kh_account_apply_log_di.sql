SELECT 
 id,
    apply_id,
    source,
    operator_id,
    operator_name,
    operator_role,
    code,
    message,
    features,
    created_by,
    created_time 
 FROM  hs_kh.account_apply_log
 WHERE  created_time >= CONCAT('{{ ds }}', ' 00:00:00')
AND created_time <= CONCAT('{{ ds }}', ' 23:59:59')
  AND  \$CONDITIONS 