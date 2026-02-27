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
    created_date,
    updated_date 
 FROM  hq_history.hq_day_data
 WHERE  kline_date >= '{{ ds_nodash }}'  AND kline_date <= '{{ ds_nodash }}'
  AND  \$CONDITIONS 