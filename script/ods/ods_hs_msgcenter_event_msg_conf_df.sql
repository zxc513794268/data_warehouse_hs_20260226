SELECT 
 id,
    code,
    biz_type,
    comm_type,
    comm_sub_type,
    biz_category,
    send_option,
    msg_mode,
    member_type,
    receiver_type,
    receiver_value,
    msg_priority,
    msg_quota_code,
    plan_name,
    msg_template_id,
    status,
    retry,
    report,
    script_id,
    features,
    created_date,
    created_by,
    updated_date,
    updated_by 
 FROM  hs_msgcenter.event_msg_conf
 WHERE  1=1
  AND  \$CONDITIONS 