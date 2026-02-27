SELECT 
 id,
    coupon_template_id,
    data_type,
    stock_code,
    stock_num,
    cap_personal,
    deleted,
    created_time,
    created_by,
    updated_time,
    updated_by 
 FROM  hs_coupon.stock_card
 WHERE (updated_time >= '{{ ds }}') 
 AND  \$CONDITIONS 