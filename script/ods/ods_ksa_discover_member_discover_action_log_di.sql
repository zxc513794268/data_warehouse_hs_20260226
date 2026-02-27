SELECT 
 id,
    member_id,
    action_type,
    stock_code,
    data_type,
    action_date,
    created_by,
    created_time,
    updated_by,
    updated_time 
 FROM  hs_discover.member_discover_action_log
 WHERE   updated_time >= CONCAT('{{ ds }}', ' 00:00:00')  AND updated_time <= CONCAT('{{ ds }}', ' 23:59:59')
  AND  \$CONDITIONS 