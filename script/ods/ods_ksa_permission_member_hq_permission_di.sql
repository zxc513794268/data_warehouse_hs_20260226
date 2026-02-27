SELECT 
 id,
    member_id,
    permission,
    device_type,
    status,
    start_date,
    end_date,
    is_forever,
    remark,
    created_date,
    updated_date,
    created_by,
    updated_by 
 FROM  hs_hq_permission.member_hq_permission
 WHERE  (updated_date >= '{{ ds }}')
  AND  \$CONDITIONS 