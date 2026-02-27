SELECT 
 id,
    security_code,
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
    created_date,
    updated_date 
 FROM  hs_us_hq.us_hq_minutes_120_data_4
 WHERE  kline_date ='{{ ds_nodash }}'
  AND  \$CONDITIONS 