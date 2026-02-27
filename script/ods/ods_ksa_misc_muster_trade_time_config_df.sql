SELECT 
 id,
    system_bit,
    plate,
    type,
    period_no,
    period_name,
    start_time,
    end_time,
    order_new_bit,
    order_cancel_bit,
    order_replace_bit,
    report_order_new_bit,
    report_order_cancel_bit,
    report_order_replace_bit,
    status,
    flag_bit,
    features,
    create_time_utc,
    update_time_utc,
    order_time_in_force_new_bit,
    order_time_in_force_cancel_bit,
    order_time_in_force_replace_bit,
    report_time_in_force_new_bit,
    report_time_in_force_cancel_bit,
    report_time_in_force_replace_bit 
 FROM  orionbroker.muster_trade_time_config
 WHERE  1=1
  AND  \$CONDITIONS 