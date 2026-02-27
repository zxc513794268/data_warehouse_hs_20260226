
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
FROM  hq_history.hq_minutes_data_29
WHERE  kline_date ='{{ ds_nodash }}'
   AND  \$CONDITIONS
