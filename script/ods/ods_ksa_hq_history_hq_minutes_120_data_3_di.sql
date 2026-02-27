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
    ext_volume,
    turnOver,
    kline_dateTime,
    created_date,
    updated_date,
    vwap 
 FROM  hq_history.hq_minutes_120_data_3
 WHERE  kline_date ='{{ ds_nodash }}'
  AND  \$CONDITIONS 