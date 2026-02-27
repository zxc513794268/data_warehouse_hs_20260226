SELECT 
 id,
    spu_id,
    locale,
    name,
    description,
    purchase_desc,
    deleted,
    created_by,
    updated_by,
    created_time,
    updated_time 
 FROM  hs_mall.mall_quote_product_i18n
 WHERE  1=1
  AND  \$CONDITIONS 