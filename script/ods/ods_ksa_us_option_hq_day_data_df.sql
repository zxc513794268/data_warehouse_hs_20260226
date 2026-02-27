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
 FROM  hs_us_option_hq.hq_day_data
 WHERE  1=1
  AND  \$CONDITIONS 