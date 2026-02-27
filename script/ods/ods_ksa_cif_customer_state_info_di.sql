SELECT 
 id,
    member_id,
    hs_no,
    register_time,
    opened_time,
    sa_opened_time,
    us_opened_time,
    sa_open_market_status,
    us_open_market_status,
    sa_opened_channel,
    us_opened_channel,
    first_deposit_time,
    first_deposit_currency,
    first_deposit_actual_amount,
    first_deposit_channel,
    first_stock_deposit_time,
    first_stock_deposit_currency,
    first_stock_deposit_actual_amount,
    first_stock_deposit_channel,
    created_by,
    created_time,
    updated_by,
    updated_time 
 FROM  hs_cif.customer_state_info
 WHERE  (updated_time >= '{{ ds }}')
  AND  \$CONDITIONS 