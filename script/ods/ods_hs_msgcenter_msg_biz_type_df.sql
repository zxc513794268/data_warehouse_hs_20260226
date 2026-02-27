SELECT 
 id,
    description,
    principal,
    system_name,
    created_date,
    updated_date,
    created_by,
    updated_by,
    category_id 
 FROM  hs_msgcenter.msg_biz_type
 WHERE  1=1
  AND  \$CONDITIONS 