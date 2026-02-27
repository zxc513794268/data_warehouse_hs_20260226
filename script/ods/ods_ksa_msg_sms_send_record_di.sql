SELECT 
 id,
    source,
    msg_type,
    relate_id,
    member_id,
    country_code,
    mobile,
    content,
    paid_count,
    priority,
    send_type,
    send_status,
    mobile_type,
    is_retry,
    retry_delay,
    retry_count,
    gateway,
    gateway_msg_id,
    gateway_result,
    created_date,
    send_date,
    member_type,
    created_by,
    updated_by,
    updated_date 
 FROM  hs_msgcenter.sms_send_record
 WHERE (updated_date >= '{{ ds }}') 
 AND  \$CONDITIONS 