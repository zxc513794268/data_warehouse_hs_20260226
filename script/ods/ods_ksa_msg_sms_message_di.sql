SELECT 
 id,
    type,
    send_type,
    template_id,
    member_id,
    country_code,
    mobile,
    name,
    mask_content,
    src_content,
    status,
    send_by,
    biz_type,
    msg_task_id,
    event_log_id,
    created_date,
    updated_date,
    remark,
    member_type,
    created_by,
    updated_by 
 FROM  hs_msgcenter.sms_message
 WHERE (updated_date >= '{{ ds }}') 
 AND  \$CONDITIONS 