SELECT 
 id,
    order_id,
    product_id,
    product_category,
    product_type,
    product_num,
    product_unit,
    pay_amount,
    pay_currency,
    product_snapshot,
    created_by,
    updated_by,
    created_time,
    updated_time 
 FROM  hs_mall.mall_order_item
 WHERE  (updated_time >= '{{ ds }}')
  AND  \$CONDITIONS 