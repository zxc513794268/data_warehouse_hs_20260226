SELECT 
 id,
    member_id,
    biz_type,
    control_type,
    status,
    remark,
    deleted,
    created_time,
    created_by,
    updated_time,
    updated_by 
 FROM  hs_app_config.biz_access_control
 WHERE  1=1
  AND  \$CONDITIONS 