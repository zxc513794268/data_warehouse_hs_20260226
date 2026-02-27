SELECT 
 id,
    mall_type,
    spu_id,
    product_type,
    store_type,
    store_product_id,
    image,
    stock_quantity,
    sell_status,
    price_original,
    price_selling,
    price_currency,
    recommend,
    deleted,
    display_no,
    features,
    features_version,
    created_by,
    updated_by,
    created_time,
    updated_time,
    store_group_id 
 FROM  hs_mall.mall_product
 WHERE  1=1
  AND  \$CONDITIONS 