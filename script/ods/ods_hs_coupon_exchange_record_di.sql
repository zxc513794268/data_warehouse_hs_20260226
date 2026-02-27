SELECT 
 id,
    member_id,
    member_coupon_id,
    market_type,
    coupon_type,
    gift_quantity,
    cost_price,
    currency,
    status,
    handled_time,
    arrival_time,
    failed_reason,
    features,
    version,
    deleted,
    remark,
    created_time,
    created_by,
    updated_time,
    updated_by 
 FROM  hs_coupon.coupon_exchange_record
 WHERE  (updated_time >= '{{ ds }}')
  AND  \$CONDITIONS 