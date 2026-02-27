SELECT 
 id,
    present_date,
    system_bit,
    trade_day_bit,
    trade_half_bit,
    settle_day_bit,
    settled_bit,
    flag_bit,
    features,
    create_time_utc,
    update_time_utc 
 FROM  orionbroker.muster_trade_date_plan
 WHERE  1=1
  AND  \$CONDITIONS 