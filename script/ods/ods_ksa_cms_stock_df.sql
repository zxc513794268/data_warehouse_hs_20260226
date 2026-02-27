SELECT 
 id,
    code,
    data_type,
    name,
    en_name,
    trade_name,
    trade_en_name,
    alias,
    filter_words,
    status,
    created_date,
    created_by,
    updated_date,
    updated_by 
 FROM  hs_cms.cms_stock
 WHERE  1=1
  AND  \$CONDITIONS 