SELECT 
 id,
    trading_calendar_type,
    natural_date,
    trading_day_type,
    settlement_day_type,
    is_cleared,
    create_by,
    update_by,
    create_time,
    update_time 
 FROM  orionbroker.trading_calendar_date
 WHERE  1=1
  AND  \$CONDITIONS 