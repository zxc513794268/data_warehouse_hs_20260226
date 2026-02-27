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
 WHERE  kline_date =  date_format('${last_trade_date_us}','%Y%m%d')
  AND  \$CONDITIONS 