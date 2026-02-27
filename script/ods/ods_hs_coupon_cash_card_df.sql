SELECT 
 id,
    coupon_template_id,
    currency,
    amount,
    deleted,
    created_time,
    created_by,
    updated_time,
    updated_by 
 FROM  hs_coupon.cash_card
 WHERE  1=1
  AND  \$CONDITIONS 