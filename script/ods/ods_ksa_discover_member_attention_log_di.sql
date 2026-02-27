SELECT 
 id,
    member_id,
    category_id,
    category_level,
    oper_type,
    settled,
    direction,
    created_by,
    created_time,
    updated_by,
    updated_time,
    score 
 FROM  hs_discover.member_attention_log
 WHERE   updated_time >= CONCAT('{{ ds }}', ' 00:00:00')  AND updated_time <= CONCAT('{{ ds }}', ' 23:59:59')
  AND  \$CONDITIONS 