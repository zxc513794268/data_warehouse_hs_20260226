SELECT 
 id,
    status,
    total_count,
    success_count,
    do_send_time,
    comm_type,
    comm_sub_type,
    biz_type,
    send_option,
    msg_mode,
    event_msg_conf_id,
    redirect_type,
    redirect_value,
    features,
    created_date,
    updated_date 
 FROM  hs_msgcenter.msg_event_log_{curr_quarter}
 WHERE  created_date >= CONCAT('{{ ds }}', ' 00:00:00')
  AND created_date <= CONCAT('{{ ds }}', ' 23:59:59')
  AND  \$CONDITIONS 