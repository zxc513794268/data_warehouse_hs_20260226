SELECT 
 id,
    imei,
    push_third_type,
    push_third_no,
    member_id,
    title,
    content,
    biz_type,
    msg_task_id,
    event_log_id,
    redirect_type,
    redirect_value,
    status,
    reach_status,
    send_time,
    features,
    expire_date,
    created_date,
    remark,
    member_type,
    created_by,
    updated_by,
    updated_date 
 FROM  hs_msgcenter.push_message
 WHERE created_date >= CONCAT('{{ ds }}', ' 00:00:00')
   AND created_date <= CONCAT('{{ ds }}', ' 23:59:59')
 AND  \$CONDITIONS 