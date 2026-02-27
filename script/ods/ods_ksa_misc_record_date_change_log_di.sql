SELECT 
 id,
    balance_log_date,
    log_type,
    before_json_content,
    end_json_content,
    remarks,
    operator_id,
    login_id,
    operator_name,
    operator_ip1,
    operator_ip2,
    operator_machine_id,
    operator_machine_trace_id,
    operator_mac_addr,
    operation_date,
    from_source_type,
    from_source_id,
    from_channel_id,
    status,
    flag_bit,
    features,
    create_time,
    update_time 
 FROM  bss_misc.record_date_change_log
 WHERE  BALANCE_LOG_DATE='{{ ds_nodash }}'
  AND  \$CONDITIONS 