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
 FROM  hs_hq.hq_day_data
 WHERE  kline_date >= CONCAT('{{ ds }}', ' 00:00:00')
   AND kline_date <= CONCAT('{{ ds }}', ' 23:59:59')
  AND  \$CONDITIONS 