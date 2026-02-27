SELECT 
 id,
    biz_type,
    member_id,
    comm_sub_type,
    relate_id,
    email,
    third_type,
    status,
    send_time,
    gateway_result,
    feature,
    created_by,
    updated_by,
    created_time,
    updated_time 
 FROM  hs_msgcenter.email_send_record
 WHERE (updated_time >= '{{ ds }}') 
 AND  \$CONDITIONS 