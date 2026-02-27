SELECT 
 id,
    member_id,
    member_coupon_id,
    market_type,
    security_types,
    currency,
    rebate_ratio,
    max_amount_per_order,
    max_rebate_total,
    rebate_sum,
    contract_start_time,
    contract_end_time,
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
 FROM  hs_coupon.member_rebate_contract
 WHERE  (updated_time >= '{{ ds }}')
  AND  \$CONDITIONS 