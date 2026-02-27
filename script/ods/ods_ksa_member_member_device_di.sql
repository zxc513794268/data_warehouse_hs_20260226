SELECT 
 id,
    member_id,
    device_name,
    device_type,
    device_no,
    last_login_time,
    sell_client,
    app_type,
    app_version,
    status,
    features,
    created_time,
    updated_time 
 FROM  hs_member.member_device
 WHERE  (updated_time >= '{{ ds }}')
  AND  \$CONDITIONS 