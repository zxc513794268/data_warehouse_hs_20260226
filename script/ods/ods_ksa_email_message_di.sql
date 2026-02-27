SELECT 
 id,
    member_id,
    email,
    copy,
    subject,
    template_id,
    template_params,
    mask_content,
    src_content,
    attache_path,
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
 FROM  hs_msgcenter.email_message
 WHERE (updated_date >= '{{ ds }}') 
 AND  \$CONDITIONS 