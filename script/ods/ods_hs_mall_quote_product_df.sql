SELECT 
 id,
    mall_type,
    market_type,
    quote_type,
    quote_permission,
    quote_terminal,
    visible_status,
    quote_image,
    mutex_quote,
    detail_uri,
    display_no,
    created_by,
    updated_by,
    created_time,
    updated_time 
 FROM  hs_mall.mall_quote_product
 WHERE  1=1
  AND  \$CONDITIONS 