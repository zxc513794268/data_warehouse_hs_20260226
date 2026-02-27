SELECT 
 id,
    member_id,
    stock_code,
    stock_name,
    stock_price,
    order_num,
    updated_date,
    created_date,
    data_type,
    group_id,
    optional_date,
    deleted 
 FROM  hs_userinfo.member_optional_stock
 WHERE  (updated_date >= '{{ ds }}')
  AND  \$CONDITIONS 