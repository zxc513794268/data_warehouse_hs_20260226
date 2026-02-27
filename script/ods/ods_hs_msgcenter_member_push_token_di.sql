SELECT 
 id,
    member_id,
    imei,
    push_third_type,
    send_key,
    send_key_status,
    device_push_disabled,
    member_login,
    sell_client,
    app_type,
    app_version,
    lang,
    status,
    create_time,
    update_time,
    created_by,
    updated_by 
 FROM  hs_msgcenter.member_push_token
 WHERE  (update_time >= '{{ ds }}')
  AND  \$CONDITIONS 