SELECT 
 id,
    security_code,
    data_type,
    kline_date,
    kline_time,
    open,
    high,
    low,
    close,
    pre_close,
    volume,
    turnOver,
    kline_dateTime,
    trade_session_type,
    created_date,
    updated_date 
 FROM  hq_history_us.us_hq_ptrade_minutes_120_data_3
 WHERE  kline_date ='{{ ds_nodash }}'
  AND  \$CONDITIONS 