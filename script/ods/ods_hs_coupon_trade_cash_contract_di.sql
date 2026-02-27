SELECT 
 id,
    member_id,
    member_coupon_id,
    market_type,
    fund_account,
    order_type,
    trade_order_id,
    cond_order_id,
    currency,
    max_cash_total,
    cash_amount,
    actual_cash_amount,
    unbind,
    status,
    close_type,
    closed_time,
    closed_by,
    features,
    version,
    created_time,
    created_by,
    updated_time,
    updated_by 
 FROM  hs_coupon.trade_cash_contract
 WHERE  (updated_time >= '{{ ds }}')
  AND  \$CONDITIONS 