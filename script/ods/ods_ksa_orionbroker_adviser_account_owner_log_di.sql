SELECT 
 id,
    account_owner_id,
    bfo_adviser_id,
    end_adviser_id,
    bfo_adviser_account,
    end_adviser_account,
    bfo_adviser_name,
    end_adviser_name,
    bfo_status,
    end_status,
    operator_id,
    login_id,
    operator_name,
    operator_ip1,
    operator_ip2,
    operator_machine_id,
    operator_machine_trace_id,
    operator_mac_addr,
    operation_date,
    user_action_time,
    fromSource_type,
    fromSource_id,
    from_channel_id,
    notes,
    flag_bit,
    features,
    create_time,
    update_time 
 FROM  orionbroker.adviser_account_owner_log
 WHERE  update_time >= CONCAT('{{ ds }}', ' 00:00:00')
  AND update_time <= CONCAT('{{ ds }}', ' 23:59:59')
  AND  \$CONDITIONS 