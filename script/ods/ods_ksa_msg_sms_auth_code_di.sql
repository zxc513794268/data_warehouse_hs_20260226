SELECT 
 id,
    member_id,
    auth_type,
    country_code,
    mobile,
    device_identifier,
    content,
    auth_code,
    use_status,
    created_date,
    expire_date,
    imei,
    client_ip,
    verify_count,
    updated_date,
    member_type,
    auth_way,
    created_by,
    updated_by 
 FROM  hs_msgcenter.sms_auth_code
 WHERE (updated_date >= '{{ ds }}') 
 AND  \$CONDITIONS 