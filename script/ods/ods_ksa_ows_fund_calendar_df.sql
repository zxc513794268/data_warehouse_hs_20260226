SELECT 
 id,
    category_id,
    trade_date,
    status,
    settle_flag,
    created_by,
    created_time,
    updated_by,
    updated_time,
    day_cut_time 
 FROM  hs_fund_ows.fund_calendar
 WHERE  1=1
  AND  \$CONDITIONS 