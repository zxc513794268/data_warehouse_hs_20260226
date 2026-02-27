SELECT 
 id,
    permission,
    oper_action,
    member_id,
    days,
    remark,
    created_date,
    created_by,
    device_type,
    oper_source,
    source_id,
    features,
    version 
 FROM  hs_hq_permission.member_hq_permission_log
 WHERE  created_date >= CONCAT('{{ ds }}', ' 00:00:00')
  AND created_date <= CONCAT('{{ ds }}', ' 23:59:59')
  AND  \$CONDITIONS 