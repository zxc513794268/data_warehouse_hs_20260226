SELECT 
 id,
    third_type,
    member_id,
    biz_type,
    biz_id,
    receipt_status,
    external_status,
    remark,
    receipt_date,
    created_date 
 FROM  hs_msgcenter.message_receipt
 WHERE  created_date >= CONCAT('{{ ds }}', ' 00:00:00')
  AND created_date <= CONCAT('{{ ds }}', ' 23:59:59')
  AND  \$CONDITIONS 