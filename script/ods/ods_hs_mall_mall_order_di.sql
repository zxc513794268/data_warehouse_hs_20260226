SELECT 
 id,
    mall_type,
    member_sub_id,
    member_id,
    product_category,
    pay_order_id,
    transaction_id,
    pay_channel,
    pay_amount,
    pay_currency,
    pay_status,
    order_status,
    order_generate_time,
    order_pay_time,
    order_delivery_time,
    order_refund_time,
    pay_env,
    vat_rate,
    features,
    deleted,
    created_by,
    updated_by,
    created_time,
    updated_time,
    uuid 
 FROM  hs_mall.mall_order
 WHERE (updated_time >= '{{ ds }}') 
 AND  \$CONDITIONS 